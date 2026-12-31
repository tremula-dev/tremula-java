package dev.tremula;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Fluent options container for {@code set}, {@code merge}, and {@code expire} operations.
 */
public final class SetOptions {
    private final Long ttlMs;
    private final Long ttlS;
    private final Long idleTtlMs;
    private final Instant expiresAt;
    private final boolean nx;
    private final boolean xx;
    private final boolean keepTtl;
    private final Long ifVersion;
    private final String consistency;

    private SetOptions(Builder b) {
        this.ttlMs = b.ttlMs;
        this.ttlS = b.ttlS;
        this.idleTtlMs = b.idleTtlMs;
        this.expiresAt = b.expiresAt;
        this.nx = b.nx;
        this.xx = b.xx;
        this.keepTtl = b.keepTtl;
        this.ifVersion = b.ifVersion;
        this.consistency = b.consistency;
    }

    public static Builder builder() {
        return new Builder();
    }

    public Map<String, Object> toMap() {
        Map<String, Object> map = new LinkedHashMap<>();
        if (consistency != null) {
            map.put("consistency", consistency);
        }
        if (ttlMs != null) {
            map.put("ttl_ms", ttlMs);
        }
        if (ttlS != null) {
            map.put("ttl_ms", ttlS * 1000L);
        }
        if (idleTtlMs != null) {
            map.put("idle_ttl_ms", idleTtlMs);
        }
        if (expiresAt != null) {
            map.put("expires_at", expiresAt);
        }
        if (nx) {
            map.put("nx", Boolean.TRUE);
        }
        if (xx) {
            map.put("xx", Boolean.TRUE);
        }
        if (keepTtl) {
            map.put("keep_ttl", Boolean.TRUE);
        }
        if (ifVersion != null) {
            map.put("if_version", ifVersion);
        }
        return map.isEmpty() ? null : map;
    }

    public static final class Builder {
        private Long ttlMs;
        private Long ttlS;
        private Long idleTtlMs;
        private Instant expiresAt;
        private boolean nx;
        private boolean xx;
        private boolean keepTtl;
        private Long ifVersion;
        private String consistency;

        private Builder() {
        }

        public Builder ttlMs(long ttlMs) {
            this.ttlMs = ttlMs;
            return this;
        }

        public Builder ttlS(long ttlS) {
            this.ttlS = ttlS;
            return this;
        }

        public Builder idleTtlMs(long idleTtlMs) {
            this.idleTtlMs = idleTtlMs;
            return this;
        }

        public Builder expiresAt(Instant expiresAt) {
            this.expiresAt = expiresAt;
            return this;
        }

        public Builder nx(boolean nx) {
            this.nx = nx;
            return this;
        }

        public Builder xx(boolean xx) {
            this.xx = xx;
            return this;
        }

        public Builder keepTtl(boolean keepTtl) {
            this.keepTtl = keepTtl;
            return this;
        }

        public Builder ifVersion(long ifVersion) {
            this.ifVersion = ifVersion;
            return this;
        }

        public Builder consistency(String consistency) {
            this.consistency = consistency;
            return this;
        }

        public SetOptions build() {
            return new SetOptions(this);
        }
    }
}
