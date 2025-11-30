package ru.itmo.reliability.raft.server;

import ru.itmo.reliability.raft.common.model.Command;
import ru.itmo.reliability.raft.raft.RaftNode;
import ru.itmo.reliability.raft.common.rpc.AppendEntriesRequest;
import ru.itmo.reliability.raft.common.rpc.AppendEntriesResponse;
import ru.itmo.reliability.raft.common.rpc.RequestVoteRequest;
import ru.itmo.reliability.raft.common.rpc.RequestVoteResponse;
import ru.itmo.reliability.raft.storage.KeyValueStore;

import java.util.concurrent.CompletableFuture;

public class RaftKVService {
    private final RaftNode raftNode;
    private final KeyValueStore kvStore;

    public RaftKVService(RaftNode raftNode, KeyValueStore kvStore) {
        this.raftNode = raftNode;
        this.kvStore = kvStore;
    }

    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        return raftNode.handleRequestVote(request);
    }

    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        return raftNode.handleAppendEntries(request);
    }

    public String get(String key) {
        // Eventual consistency read
        return kvStore.get(key);
    }

    public CompletableFuture<Boolean> put(String key, String value) {
        if (raftNode.getRole() != RaftNode.Role.LEADER) {
            return CompletableFuture.completedFuture(false);
        }
        return raftNode.replicateCommand(Command.put(key, value));
    }

    public CompletableFuture<Boolean> delete(String key) {
        if (raftNode.getRole() != RaftNode.Role.LEADER) {
            return CompletableFuture.completedFuture(false);
        }
        return raftNode.replicateCommand(Command.delete(key));
    }

    public String getDebugInfo() {
        return String.format("Role: %s\nTerm: %d\nLeader: %s\n",
                raftNode.getRole(), raftNode.getCurrentTerm(), raftNode.getLeaderId());
    }

    public boolean isLeader() {
        return raftNode.getRole() == RaftNode.Role.LEADER;
    }

    public String getLeaderId() {
        return raftNode.getLeaderId();
    }
}

