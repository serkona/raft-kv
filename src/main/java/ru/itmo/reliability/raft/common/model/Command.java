package ru.itmo.reliability.raft.common.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class Command {
    private CommandType type;
    private String key;
    private String value;

    public static Command put(String key, String value) {
        return new Command(CommandType.PUT, key, value);
    }

    public static Command delete(String key) {
        return new Command(CommandType.DELETE, key, null);
    }
}

