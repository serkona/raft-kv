package ru.itmo.reliability.raft.raft;

import lombok.Getter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import ru.itmo.reliability.raft.common.model.Command;
import ru.itmo.reliability.raft.common.model.CommandType;
import ru.itmo.reliability.raft.common.model.LogEntry;
import ru.itmo.reliability.raft.common.rpc.*;
import ru.itmo.reliability.raft.storage.KeyValueStore;
import ru.itmo.reliability.raft.raft.client.Client;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class RaftNode {
    private static final Logger logger = LoggerFactory.getLogger(RaftNode.class);

    private final String nodeId;
    private final PersistentState persistentState;
    private final StateMachine stateMachine;
    private final Client client;
    private final List<String> peers = new ArrayList<>();
    
    // Изменяемое состояние на всех серверах
    private int commitIndex = 0;
    private int lastApplied = 0;

    // Изменяемое состояние на лидерах
    private final Map<String, Integer> nextIndex = new ConcurrentHashMap<>();
    private final Map<String, Integer> matchIndex = new ConcurrentHashMap<>();

    @Getter
    private Role role = Role.FOLLOWER;
    @Getter
    private String leaderId = null;
    
    private final Map<Integer, CompletableFuture<Boolean>> pendingRequests = new ConcurrentHashMap<>();
    
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
    private ScheduledFuture<?> electionTimeoutTask;
    private ScheduledFuture<?> heartbeatTask;
    
    private final Random random = new Random();
    
    // Таймауты в мс
    private static final int MIN_ELECTION_TIMEOUT = 1500; // Увеличено для стабильности в медленных средах (например, Docker на Mac)
    private static final int MAX_ELECTION_TIMEOUT = 3000;
    private static final int HEARTBEAT_INTERVAL = 500;

    public enum Role {
        FOLLOWER, CANDIDATE, LEADER
    }

    public RaftNode(String nodeId, KeyValueStore kvStore, Client client, String clusterConfig, String dataDir) {
        this.nodeId = nodeId;
        this.stateMachine = entry -> {
            Command cmd = entry.getCommand();
            if (cmd == null)  {
                return;
            }
            if (cmd.getType() == CommandType.PUT) {
                kvStore.put(cmd.getKey(), cmd.getValue());
            } else if (cmd.getType() == CommandType.DELETE) {
                kvStore.delete(cmd.getKey());
            }
        };
        this.client = client;
        this.persistentState = new PersistentState(dataDir);
        this.commitIndex = persistentState.getCommitIndex();
        
        // Убедимся, что журнал начинается с пустой записи
        if (persistentState.getLog().isEmpty()) {
            persistentState.appendLog(new LogEntry(0, null, 0));
        }

        parseClusterConfig(clusterConfig);
    }

    private void parseClusterConfig(String config) {
        // формат конфига: id=host:port,id2=host:port
        String[] nodes = config.split(",");
        for (String node : nodes) {
            String[] parts = node.split("=");
            if (parts.length == 2) {
                String id = parts[0];
                if (!id.equals(this.nodeId)) {
                    peers.add(id);
                }
            }
        }
    }

    public synchronized void start() {
        logger.info("Starting node {}, term {}", nodeId, persistentState.getCurrentTerm());
        applyLog();
        resetElectionTimeout();
    }

    // --- RPC Handlers ---

    public synchronized RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        int currentTerm = persistentState.getCurrentTerm();
        
        if (request.getTerm() > currentTerm) {
            stepDown(request.getTerm());
        }

        boolean voteGranted = false;
        if (request.getTerm() >= currentTerm) {
            // Проверяем голосовали ли в этом сроке
            boolean canVote = (persistentState.getVotedFor() == null || persistentState.getVotedFor().equals(request.getCandidateId()));
            
            // Проверяем актуальность журнала
            LogEntry lastLogEntry = getLastLogEntry();
            int myLastLogTerm = lastLogEntry.getTerm();
            int myLastLogIndex = lastLogEntry.getIndex();
            
            boolean isLogUpToDate = (request.getLastLogTerm() > myLastLogTerm) ||
                                    (request.getLastLogTerm() == myLastLogTerm && request.getLastLogIndex() >= myLastLogIndex);

            if (canVote && isLogUpToDate) {
                voteGranted = true;
                persistentState.saveState(request.getTerm(), request.getCandidateId());
                resetElectionTimeout();
            }
        }

        return new RequestVoteResponse(persistentState.getCurrentTerm(), voteGranted);
    }

    public synchronized AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        int currentTerm = persistentState.getCurrentTerm();
        
        if (request.getTerm() < currentTerm) {
            return new AppendEntriesResponse(currentTerm, false);
        }
        
        if (request.getTerm() > currentTerm) {
            stepDown(request.getTerm());
        }
        
        // Если получаем AppendEntries от текущего (или нового) лидера, мы - подписчик
        if (role == Role.CANDIDATE) {
            stepDown(request.getTerm());
        }
        
        leaderId = request.getLeaderId();
        resetElectionTimeout();
        
        // Проверка согласованности
        LogEntry prevLogEntry = persistentState.getLogEntry(request.getPrevLogIndex());
        if (prevLogEntry == null || prevLogEntry.getTerm() != request.getPrevLogTerm()) {
            return new AppendEntriesResponse(currentTerm, false);
        }
        
        // Добавляем новые записи
        List<LogEntry> newEntries = request.getEntries();
        int index = request.getPrevLogIndex();
        
        for (LogEntry entry : newEntries) {
            index++;
            LogEntry existing = persistentState.getLogEntry(index);
            if (existing != null) {
                if (existing.getTerm() != entry.getTerm()) {
                    // Конфликт, урезаем журнал
                    persistentState.truncateLog(index);
                    persistentState.appendLog(entry);
                }
                // Если термы совпадают, ничего не делаем (идемпотентность)
            } else {
                persistentState.appendLog(entry);
            }
        }
        
        // Обновляем индекс фиксации
        if (request.getLeaderCommit() > commitIndex) {
            commitIndex = Math.min(request.getLeaderCommit(), getLastLogEntry().getIndex()); // коммитим последнее, что есть на диске изх сказанного лидером
            persistentState.saveCommitIndex(commitIndex);
            applyLog();
        }
        
        return new AppendEntriesResponse(currentTerm, true);
    }
    
    // --- Client API ---
    
    public synchronized CompletableFuture<Boolean> replicateCommand(Command command) {
        if (role != Role.LEADER) {
            return CompletableFuture.completedFuture(false);
        }
        
        LogEntry entry = new LogEntry(persistentState.getCurrentTerm(), command, getLastLogEntry().getIndex() + 1);
        persistentState.appendLog(entry);
        
        // Лидер автоматически считает, что у него всё совпадает
        matchIndex.put(nodeId, entry.getIndex());
        
        CompletableFuture<Boolean> future = new CompletableFuture<>();
        pendingRequests.put(entry.getIndex(), future);
        
        // Запускаем немедленную репликацию (опционально, или ждем heartbeat)
        sendHeartbeats();
        
        return future;
    }
    
    // --- Internal Logic ---

    private void stepDown(int newTerm) {
        persistentState.saveState(newTerm, null);
        role = Role.FOLLOWER;
        leaderId = null;
        if (heartbeatTask != null) {
            heartbeatTask.cancel(false);
        }
        
        // Fail all pending requests
        for (CompletableFuture<Boolean> future : pendingRequests.values()) {
            future.complete(false);
        }
        pendingRequests.clear();

        resetElectionTimeout();
    }

    private void resetElectionTimeout() {
        if (electionTimeoutTask != null && !electionTimeoutTask.isDone()) {
            electionTimeoutTask.cancel(false);
        }
        
        if (role != Role.LEADER) {
            int timeout = MIN_ELECTION_TIMEOUT + random.nextInt(MAX_ELECTION_TIMEOUT - MIN_ELECTION_TIMEOUT); // избегаем одновременного начала выборов
            electionTimeoutTask = scheduler.schedule(this::startElection, timeout, TimeUnit.MILLISECONDS);
        }
    }

    private synchronized void startElection() {
        if (role == Role.LEADER) return;
        
        logger.info("Starting election for term {}", persistentState.getCurrentTerm() + 1);
        
        role = Role.CANDIDATE;
        persistentState.saveState(persistentState.getCurrentTerm() + 1, nodeId);
        
        AtomicInteger votes = new AtomicInteger(1); // Голосуем за себя
        int neededVotes = (peers.size() + 1) / 2 + 1;
        
        // Запрашиваем голоса
        for (String peer : peers) {
            RequestVoteRequest request = new RequestVoteRequest();
            request.setTerm(persistentState.getCurrentTerm());
            request.setCandidateId(nodeId);
            LogEntry last = getLastLogEntry();
            request.setLastLogIndex(last.getIndex());
            request.setLastLogTerm(last.getTerm());
            
            client.sendRequestVote(peer, request).thenAccept(response -> {
                synchronized (this) {
                    if (response.getTerm() > persistentState.getCurrentTerm()) {
                        stepDown(response.getTerm());
                        return;
                    }
                    if (role != Role.CANDIDATE) return;
                    
                    if (response.isVoteGranted()) {
                        if (votes.incrementAndGet() >= neededVotes) {
                            becomeLeader();
                        }
                    }
                }
            });
        }
        
        resetElectionTimeout();
    }

    private void becomeLeader() {
        logger.info("Became Leader for term {}", persistentState.getCurrentTerm());
        role = Role.LEADER;
        leaderId = nodeId;
        if (electionTimeoutTask != null) electionTimeoutTask.cancel(false);
        
        // Инициализируем состояние лидера
        for (String peer : peers) {
            nextIndex.put(peer, getLastLogEntry().getIndex() + 1);
            matchIndex.put(peer, 0);
        }
        
        // Запускаем heartbeat
        heartbeatTask = scheduler.scheduleAtFixedRate(this::sendHeartbeats, 0, HEARTBEAT_INTERVAL, TimeUnit.MILLISECONDS);
    }

    private synchronized void sendHeartbeats() {
        if (role != Role.LEADER) return;
        
        for (String peer : peers) {
            int next = nextIndex.getOrDefault(peer, 1);
            LogEntry prevLogEntry = persistentState.getLogEntry(next - 1);
            List<LogEntry> entries = new ArrayList<>();
            // Если next валиден, берем записи от next до конца
            int lastLogIndex = getLastLogEntry().getIndex();
            if (lastLogIndex >= next) {
               for (int i = next; i <= lastLogIndex; i++) {
                   entries.add(persistentState.getLogEntry(i));
               }
            }

            AppendEntriesRequest request = new AppendEntriesRequest();
            request.setTerm(persistentState.getCurrentTerm());
            request.setLeaderId(nodeId);
            request.setPrevLogIndex(prevLogEntry.getIndex());
            request.setPrevLogTerm(prevLogEntry.getTerm());
            request.setEntries(entries);
            request.setLeaderCommit(commitIndex);
            
            client.sendAppendEntries(peer, request).thenAccept(response -> {
                synchronized (this) {
                    if (response.getTerm() > persistentState.getCurrentTerm()) {
                        stepDown(response.getTerm());
                        return;
                    }
                    if (role != Role.LEADER) return;
                    
                    if (response.isSuccess()) {
                        matchIndex.put(peer, next + entries.size() - 1);
                        nextIndex.put(peer, next + entries.size());
                        updateCommitIndex();
                    } else {
                        // Уменьшаем nextIndex и повторяем (экспоненциальная задержка или шаг на 1)
                        nextIndex.put(peer, Math.max(1, nextIndex.get(peer) - 1));
                    }
                }
            });
        }
    }

    private void updateCommitIndex() {
        // Если существует N такое, что N > commitIndex, большинство matchIndex[i] >= N, и log[N].term == currentTerm: устанавливаем commitIndex = N
        int N = commitIndex + 1;
        while (true) {
            final int testN = N;
            if (testN > getLastLogEntry().getIndex()) break;
            
            LogEntry entry = persistentState.getLogEntry(testN);
            if (entry.getTerm() != persistentState.getCurrentTerm()) {
                N++;
                continue;
            }

            int count = 1; // Считаем себя
            for (String peer : peers) {
                if (matchIndex.getOrDefault(peer, 0) >= testN) {
                    count++;
                }
            }
            
            if (count > (peers.size() + 1) / 2) {
                commitIndex = testN;
                persistentState.saveCommitIndex(commitIndex);
                N++;
            } else {
                break;
            }
        }
        applyLog();
    }

    private void applyLog() {
        while (commitIndex > lastApplied) {
            lastApplied++;
            LogEntry entry = persistentState.getLogEntry(lastApplied);
            logger.info("Applying entry: {}", entry.getCommand());
            stateMachine.apply(entry);
            
            // Notify client if waiting
            CompletableFuture<Boolean> future = pendingRequests.remove(lastApplied);
            if (future != null) {
                future.complete(true);
            }
        }
    }

    private LogEntry getLastLogEntry() {
        List<LogEntry> log = persistentState.getLog();
        return log.get(log.size() - 1);
    }

    public int getCurrentTerm() {
        return persistentState.getCurrentTerm();
    }
}
