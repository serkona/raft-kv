package ru.itmo.reliability.raft.storage;

import java.util.concurrent.ConcurrentHashMap;
import java.util.Map;

public class InMemoryKeyValueStore implements KeyValueStore {
    private final Map<String, String> store = new ConcurrentHashMap<>();

    @Override
    public String get(String key) {
        return store.get(key);
    }

    @Override
    public void put(String key, String value) {
        store.put(key, value);
    }

    @Override
    public void delete(String key) {
        store.remove(key);
    }
}
