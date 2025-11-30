package ru.itmo.reliability.raft.raft;

import ru.itmo.reliability.raft.common.model.LogEntry;

public interface StateMachine {
    void apply(LogEntry entry);
}

