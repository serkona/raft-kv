package ru.itmo.reliability.raft.common.rpc;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import ru.itmo.reliability.raft.common.model.LogEntry;
import java.util.List;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class AppendEntriesRequest {
    private int term;
    private String leaderId;
    private int prevLogIndex;
    private int prevLogTerm;
    private List<LogEntry> entries;
    private int leaderCommit;
}
