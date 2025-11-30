package ru.itmo.reliability.raft.raft.client;

import ru.itmo.reliability.raft.common.rpc.AppendEntriesRequest;
import ru.itmo.reliability.raft.common.rpc.AppendEntriesResponse;
import ru.itmo.reliability.raft.common.rpc.RequestVoteRequest;
import ru.itmo.reliability.raft.common.rpc.RequestVoteResponse;

import java.util.concurrent.CompletableFuture;

public interface Client {
    CompletableFuture<AppendEntriesResponse> sendAppendEntries(String targetNodeId, AppendEntriesRequest request);
    CompletableFuture<RequestVoteResponse> sendRequestVote(String targetNodeId, RequestVoteRequest request);
}
