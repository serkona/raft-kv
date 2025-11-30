package ru.itmo.reliability.raft.raft;

import java.io.*;
import java.nio.file.*;
import java.util.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.core.type.TypeReference;
import lombok.Getter;
import ru.itmo.reliability.raft.common.model.LogEntry;

public class PersistentState {
    private final Path storageDir;
    private final ObjectMapper mapper = new ObjectMapper();
    
    @Getter
    private int currentTerm = 0;
    @Getter
    private String votedFor = null;
    @Getter
    private int commitIndex = 0;
    @Getter
    private List<LogEntry> log = new ArrayList<>();

    public PersistentState(String dataDir) {
        this.storageDir = Path.of(dataDir);
        load();
    }
    
    public synchronized void saveState(int currentTerm, String votedFor) {
        this.currentTerm = currentTerm;
        this.votedFor = votedFor;
        persistMeta();
    }

    public synchronized void saveCommitIndex(int commitIndex) {
        this.commitIndex = commitIndex;
        persistMeta();
    }
    
    public synchronized void appendLog(LogEntry entry) {
        log.add(entry);
        try {
            String json = mapper.writeValueAsString(entry) + "\n";
            Files.writeString(storageDir.resolve("log.json"), json, 
                StandardOpenOption.CREATE, StandardOpenOption.APPEND, StandardOpenOption.SYNC);
        } catch (IOException e) {
            throw new RuntimeException("Failed to append log", e);
        }
    }
    
    public synchronized void appendLogs(List<LogEntry> entries) {
        log.addAll(entries);
        try {
            StringBuilder sb = new StringBuilder();
            for (LogEntry entry : entries) {
                sb.append(mapper.writeValueAsString(entry)).append("\n");
            }
            Files.writeString(storageDir.resolve("log.json"), sb.toString(), 
                StandardOpenOption.CREATE, StandardOpenOption.APPEND, StandardOpenOption.SYNC);
        } catch (IOException e) {
            throw new RuntimeException("Failed to append logs", e);
        }
    }
    
    public synchronized void truncateLog(int index) {
         if (index >= 0 && index < log.size()) {
             log.subList(index, log.size()).clear();
             rewriteLog();
         }
    }

    private void persistMeta() {
        try {
            Map<String, Object> meta = new HashMap<>();
            meta.put("currentTerm", currentTerm);
            meta.put("votedFor", votedFor);
            meta.put("commitIndex", commitIndex);
            Files.writeString(storageDir.resolve("meta.json"), mapper.writeValueAsString(meta), 
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.SYNC);
        } catch (IOException e) {
            throw new RuntimeException("Failed to save meta", e);
        }
    }

    private void rewriteLog() {
        // тут полностью перзаписываем весь лог - можно улучшить
        try {
            Path logPath = storageDir.resolve("log.json");
            Files.deleteIfExists(logPath);
            
            if (log.isEmpty()) return;

            StringBuilder sb = new StringBuilder();
            for (LogEntry entry : log) {
                sb.append(mapper.writeValueAsString(entry)).append("\n");
            }
            Files.writeString(logPath, sb.toString(), StandardOpenOption.CREATE, StandardOpenOption.SYNC);
        } catch (IOException e) {
            throw new RuntimeException("Failed to rewrite log", e);
        }
    }

    private void load() {
        try {
            Path metaPath = storageDir.resolve("meta.json");
            if (Files.exists(metaPath)) {
                Map<String, Object> meta = mapper.readValue(metaPath.toFile(), new TypeReference<>() {});
                this.currentTerm = (Integer) meta.get("currentTerm");
                this.votedFor = (String) meta.get("votedFor");
                if (meta.containsKey("commitIndex")) {
                    this.commitIndex = (Integer) meta.get("commitIndex");
                }
            }
            
            Path logPath = storageDir.resolve("log.json");
            if (Files.exists(logPath)) {
                List<String> lines = Files.readAllLines(logPath);
                if (!lines.isEmpty() && lines.get(0).trim().startsWith("[")) {
                     this.log = new ArrayList<>(mapper.readValue(logPath.toFile(), new TypeReference<List<LogEntry>>(){}));
                     rewriteLog();
                } else {
                    this.log = new ArrayList<>();
                    for (String line : lines) {
                        if (!line.trim().isEmpty()) {
                            this.log.add(mapper.readValue(line, LogEntry.class));
                        }
                    }
                }
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to load state", e);
        }
    }

    public LogEntry getLogEntry(int index) {
        if (index < 0 || index >= log.size()) {
            return null;
        }
        return log.get(index);
    }
    
    public int getLastLogIndex() {
        return log.size() - 1;
    }
    
    public int getLastLogTerm() {
        if (log.isEmpty()) return 0;
        return log.get(log.size() - 1).getTerm();
    }
}
