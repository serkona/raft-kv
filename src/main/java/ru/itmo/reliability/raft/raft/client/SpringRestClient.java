package ru.itmo.reliability.raft.raft.client;

import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestTemplate;
import ru.itmo.reliability.raft.common.rpc.AppendEntriesRequest;
import ru.itmo.reliability.raft.common.rpc.AppendEntriesResponse;
import ru.itmo.reliability.raft.common.rpc.RequestVoteRequest;
import ru.itmo.reliability.raft.common.rpc.RequestVoteResponse;


import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

public class SpringRestClient implements Client {
    private final RestTemplate restTemplate;
    private final Map<String, String> peerAddresses = new HashMap<>();

    public SpringRestClient() {
        this.restTemplate = new RestTemplateBuilder()
                .setConnectTimeout(Duration.ofMillis(500))
                .setReadTimeout(Duration.ofMillis(1000))
                .build();
    }

    public void parseConfig(String clusterConfig) {
        String[] nodes = clusterConfig.split(",");
        for (String node : nodes) {
            String[] parts = node.split("=");
            if (parts.length == 2) {
                peerAddresses.put(parts[0], parts[1]);
            }
        }
    }

    @Override
    public CompletableFuture<AppendEntriesResponse> sendAppendEntries(String targetNodeId, AppendEntriesRequest request) {
        return sendRequest(targetNodeId, "append", request, AppendEntriesResponse.class);
    }

    @Override
    public CompletableFuture<RequestVoteResponse> sendRequestVote(String targetNodeId, RequestVoteRequest request) {
        return sendRequest(targetNodeId, "vote", request, RequestVoteResponse.class);
    }

    private <T> CompletableFuture<T> sendRequest(String targetNodeId, String endpoint, Object requestBody, Class<T> responseType) {
        String address = peerAddresses.get(targetNodeId);
        if (address == null) {
            return CompletableFuture.failedFuture(new RuntimeException("Unknown peer " + targetNodeId));
        }

        String url = "http://" + address + "/" + endpoint;

        return CompletableFuture.supplyAsync(() -> {
            try {
                HttpHeaders headers = new HttpHeaders();
                headers.setContentType(MediaType.APPLICATION_JSON);
                HttpEntity<Object> entity = new HttpEntity<>(requestBody, headers);
                return restTemplate.postForObject(url, entity, responseType);
            } catch (Exception e) {
                throw new RuntimeException("Failed to send request to " + url, e);
            }
        });
    }
}

