package ru.itmo.reliability.raft.common.rpc;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class RequestVoteResponse {
    private int term;
    private boolean voteGranted;
}
