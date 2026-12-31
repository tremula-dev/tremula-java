package dev.tremula;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;

/**
 * What a single connection can do besides {@link TremulaCommands}: prepared paths, requests without a reply, and
 * subscriptions.
 *
 * <p>Everything here is sent by one of the abstract methods, so that {@link IdentifiedClient} can't miss any of it.
 */
public abstract sealed class TremulaConnection implements TremulaCommands permits TremulaClient, IdentifiedClient {
    private static final int DEFAULT_BUFFER_SIZE = 64;

    TremulaConnection() {
    }

    /**
     * {@code forwarded} is for cluster nodes. Without a reply within {@code timeout}, the connection is taken to be broken
     * and closed.
     */
    public abstract Object call(Request request, boolean forwarded, Duration timeout);

    /**
     * Unsubscribes from a live subscription. Returns {@code false} if already closed.
     */
    public abstract boolean unsubscribe(TremulaSubscription sub);

    abstract void sendNoReply(Request request);

    abstract TremulaSubscription subscribe(Request request, int bufferSize, boolean forwarded);

    @Override
    public final Object call(Request request) {
        return call(request, false, null);
    }

    /**
     * Prepares a path template on this connection and returns the 6-byte {@code "PH"} handle.
     */
    public final byte[] preparePath(String path) {
        Objects.requireNonNull(path, "path");
        return (byte[]) call(Request.of("path.prepare", path));
    }

    /**
     * Prepares a binary path plan ({@code "PI"}) on this connection and returns the 6-byte {@code "PH"} handle.
     */
    public final byte[] preparePath(byte[] planBytes) {
        return (byte[]) call(Request.ofPlan("path.prepare", planBytes, null, null));
    }

    /**
     * Sends a request with {@code NO_REPLY} (id 0) without waiting for a server reply.
     */
    public final void sendNoReply(String op, String path, Object value, Map<String, Object> opts) {
        sendNoReply(Request.of(op, path, value, opts));
    }

    // --- Live Push Subscriptions ---

    public final TremulaSubscription watch() {
        return watch(".", DEFAULT_BUFFER_SIZE);
    }

    public final TremulaSubscription watch(String path) {
        return watch(path, DEFAULT_BUFFER_SIZE);
    }

    public final TremulaSubscription watch(String path, int bufferSize) {
        return subscribe(Request.of("watch", path != null ? path : "."), bufferSize, false);
    }

    public final TremulaSubscription streamFollow(String path) {
        return streamFollow(path, "$", DEFAULT_BUFFER_SIZE);
    }

    public final TremulaSubscription streamFollow(String path, String after) {
        return streamFollow(path, after, DEFAULT_BUFFER_SIZE);
    }

    public final TremulaSubscription streamFollow(String path, String after, int bufferSize) {
        Objects.requireNonNull(path, "path");
        Map<String, Object> opts = Map.of("after", after != null ? after : "$");
        return subscribe(Request.of("stream.follow", path, null, opts), bufferSize, false);
    }

    public final TremulaSubscription liveQuery(String queryPath) {
        return liveQuery(queryPath, DEFAULT_BUFFER_SIZE);
    }

    public final TremulaSubscription liveQuery(String queryPath, int bufferSize) {
        Objects.requireNonNull(queryPath, "queryPath");
        return subscribe(Request.of("live_query", queryPath), bufferSize, false);
    }
}
