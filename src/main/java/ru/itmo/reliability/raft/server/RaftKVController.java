package ru.itmo.reliability.raft.server;

import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import ru.itmo.reliability.raft.common.rpc.AppendEntriesRequest;
import ru.itmo.reliability.raft.common.rpc.AppendEntriesResponse;
import ru.itmo.reliability.raft.common.rpc.RequestVoteRequest;
import ru.itmo.reliability.raft.common.rpc.RequestVoteResponse;

import java.util.concurrent.ExecutionException;

@RestController
@RequiredArgsConstructor
public class RaftKVController {
    private final RaftKVService raftService;

    @PostMapping("/vote")
    public RequestVoteResponse handleVote(@RequestBody RequestVoteRequest request) {
        return raftService.handleRequestVote(request);
    }

    @PostMapping("/append")
    public AppendEntriesResponse handleAppend(@RequestBody AppendEntriesRequest request) {
        return raftService.handleAppendEntries(request);
    }

    @GetMapping("/kv")
    public ResponseEntity<String> get(@RequestParam String key) {
        String val = raftService.get(key);
        if (val == null) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok(val);
    }

    @PutMapping("/kv")
    public ResponseEntity<String> put(@RequestParam String key, @RequestParam String val) {
        if (!raftService.isLeader()) {
            return redirectToLeader();
        }
        try {
            boolean success = raftService.put(key, val).get();
            if (success) {
                return ResponseEntity.ok("OK");
            } else {
                return ResponseEntity.internalServerError().body("Failed to replicate");
            }
        } catch (InterruptedException | ExecutionException e) {
            return ResponseEntity.internalServerError().body("Error: " + e.getMessage());
        }
    }

    @DeleteMapping("/kv")
    public ResponseEntity<String> delete(@RequestParam String key) {
        if (!raftService.isLeader()) {
            return redirectToLeader();
        }
        try {
            boolean success = raftService.delete(key).get();
            if (success) {
                return ResponseEntity.ok("OK");
            } else {
                return ResponseEntity.internalServerError().body("Failed to replicate");
            }
        } catch (InterruptedException | ExecutionException e) {
            return ResponseEntity.internalServerError().body("Error: " + e.getMessage());
        }
    }

    @GetMapping("/debug")
    public String debug() {
        return raftService.getDebugInfo();
    }

    private ResponseEntity<String> redirectToLeader() {
        String leader = raftService.getLeaderId();
        if (leader != null) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body("Not Leader. Leader is " + leader);
        } else {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body("No Leader elected yet");
        }
    }
}

