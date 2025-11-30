package ru.itmo.reliability.raft.server;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ru.itmo.reliability.raft.common.model.Command;
import ru.itmo.reliability.raft.common.model.CommandType;
import ru.itmo.reliability.raft.raft.RaftNode;
import ru.itmo.reliability.raft.storage.InMemoryKeyValueStore;
import ru.itmo.reliability.raft.storage.KeyValueStore;
import ru.itmo.reliability.raft.raft.client.SpringRestClient;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

@Configuration
public class AppConfig {

    @Value("${raft.node-id}")
    private String nodeId;

    @Value("${raft.cluster}")
    private String clusterConfig;

    @Value("${raft.data-dir:./data}")
    private String dataDir;

    @Bean
    public KeyValueStore keyValueStore() {
        return new InMemoryKeyValueStore();
    }

    @Bean
    public SpringRestClient client() {
        SpringRestClient client = new SpringRestClient();
        client.parseConfig(clusterConfig);
        return client;
    }

    @Bean
    public RaftNode raftNode(KeyValueStore kvStore, SpringRestClient client) throws IOException {
        Files.createDirectories(Path.of(dataDir));
        RaftNode node = new RaftNode(nodeId, kvStore, client, clusterConfig, dataDir);
        node.start();
        return node;
    }

    @Bean
    public RaftKVService raftKVService(RaftNode raftNode, KeyValueStore kvStore) {
        return new RaftKVService(raftNode, kvStore);
    }
}

