package dev.tremula;

import java.util.Map;

/**
 * Shared command convenience surface implemented by both {@link TremulaClient} and {@link TremulaClusterClient}: all
 * {@link TremulaCommands}, and what is about their connections.
 */
public interface TremulaOperations extends TremulaCommands, AutoCloseable {

    @SuppressWarnings("unchecked")
    default Map<String, Object> hello(String token) {
        Map<String, Object> opts = token != null ? Map.of("token", token) : null;
        return (Map<String, Object>) call(Request.of("hello", null, null, opts));
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> auth(String token) {
        return (Map<String, Object>) call(Request.of("auth", null, token, null));
    }

    @Override
    void close();
}
