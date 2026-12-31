package dev.tremula;

import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Thread-safe per-slot {@link WriteId} generator and unanswered-write tracker for idempotent cluster retries.
 */
public final class WriteIds {
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final HexFormat HEX = HexFormat.of();

    /**
     * Wire representation of a Tremula write identifier: {@code [session, number, oldest]}.
     */
    public record WriteId(String session, long number, long oldest) {
        public static final int MAX_SESSION_BYTES = 64;

        public WriteId {
            Objects.requireNonNull(session, "session");
            if (session.isEmpty() || session.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > MAX_SESSION_BYTES) {
                throw new IllegalArgumentException("session must be 1.." + MAX_SESSION_BYTES + " UTF-8 bytes");
            }
            if (oldest > number) {
                throw new IllegalArgumentException("oldest (" + oldest + ") cannot exceed number (" + number + ")");
            }
        }

        public List<Object> toList() {
            return List.of(session, number, oldest);
        }

        public Request attach(Request request) {
            Map<String, Object> nextOpts = request.getOpts() != null
                    ? new LinkedHashMap<>(request.getOpts())
                    : new LinkedHashMap<>();
            nextOpts.put("write_id", toList());
            return request.withOpts(nextOpts);
        }
    }

    private final String session;
    private long nextNumber = 0L;
    private final LinkedHashSet<Long> unanswered = new LinkedHashSet<>();

    public WriteIds() {
        this(randomSession());
    }

    public WriteIds(String session) {
        this.session = Objects.requireNonNull(session, "session");
    }

    public String getSession() {
        return session;
    }

    public synchronized WriteId take() {
        long number = ++nextNumber;
        unanswered.add(number);
        long oldest = unanswered.iterator().next();
        return new WriteId(session, number, oldest);
    }

    public synchronized void answered(WriteId id) {
        if (id != null) {
            unanswered.remove(id.number());
        }
    }

    public synchronized int unansweredCount() {
        return unanswered.size();
    }

    public static String randomSession() {
        byte[] bytes = new byte[8];
        RANDOM.nextBytes(bytes);
        return HEX.formatHex(bytes);
    }
}
