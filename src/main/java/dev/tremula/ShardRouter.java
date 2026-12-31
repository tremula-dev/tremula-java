package dev.tremula;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * FNV-1a 64-bit slot router matching Tremula's shard depth rules.
 */
public final class ShardRouter {
    public static final int DEFAULT_SLOTS = 256;
    private static final long FNV_OFFSET_BASIS = 0xcbf29ce484222325L;
    private static final long FNV_PRIME = 0x100000001b3L;

    public record RouteResult(Integer slot, String ownerKey) {
        private static final RouteResult SCATTER = new RouteResult(null, null);

        public boolean isSingleShard() {
            return slot != null;
        }

        public static RouteResult scatter() {
            return SCATTER;
        }
    }

    private record Rule(List<String> prefixKeys, int depth) {
    }

    private final int slotCount;
    private final int defaultDepth;
    private final List<Rule> sortedRules;
    private final Map<String, Integer> rulesMap;

    public ShardRouter() {
        this(DEFAULT_SLOTS, 1, Map.of());
    }

    public ShardRouter(int slotCount) {
        this(slotCount, 1, Map.of());
    }

    public ShardRouter(int slotCount, int defaultDepth, Map<String, Integer> rules) {
        if (slotCount < 1) {
            throw new IllegalArgumentException("slotCount must be >= 1");
        }
        if (defaultDepth < 1) {
            throw new IllegalArgumentException("defaultDepth must be >= 1");
        }
        this.slotCount = slotCount;
        this.defaultDepth = defaultDepth;

        List<Rule> parsed = new ArrayList<>();
        Map<String, Integer> copy = new LinkedHashMap<>();
        if (rules != null) {
            for (Map.Entry<String, Integer> entry : rules.entrySet()) {
                String prefix = entry.getKey();
                int depth = entry.getValue();
                if (depth < 1) {
                    throw new IllegalArgumentException("Shard depth must be >= 1");
                }
                List<String> keys = extractLeadingKeys(prefix);
                if (keys.isEmpty() || !String.join(".", keys).equals(prefix)) {
                    throw new InvalidPathException("Shard rule prefix must consist of simple key segments: " + prefix);
                }
                if (depth < keys.size()) {
                    throw new IllegalArgumentException("Shard depth (" + depth + ") cannot be smaller than prefix length (" + keys.size() + ")");
                }
                parsed.add(new Rule(List.copyOf(keys), depth));
                copy.put(prefix, depth);
            }
        }
        // Longest prefix first so first match wins.
        parsed.sort(Comparator.comparingInt((Rule r) -> r.prefixKeys().size()).reversed());
        this.sortedRules = List.copyOf(parsed);
        this.rulesMap = Collections.unmodifiableMap(copy);
    }

    public int getSlotCount() {
        return slotCount;
    }

    public int getDefaultDepth() {
        return defaultDepth;
    }

    public Map<String, Integer> getRules() {
        return rulesMap;
    }

    /**
     * Routes {@code path} to a single slot and ownership root, or {@link RouteResult#scatter()} when it spans multiple slots.
     */
    public RouteResult route(String path) {
        if (path == null || path.isEmpty()) {
            return RouteResult.scatter();
        }
        List<String> leading = extractLeadingKeys(path);
        if (leading.isEmpty()) {
            return RouteResult.scatter();
        }
        int targetDepth = targetDepthFor(leading);
        if (leading.size() < targetDepth) {
            return RouteResult.scatter();
        }
        int slot = hashSlot(leading, targetDepth);
        String ownerKey = targetDepth == 1
                ? leading.get(0)
                : String.join(".", leading.subList(0, targetDepth));
        return new RouteResult(slot, ownerKey);
    }

    /**
     * Convenience method returning just the slot index, or {@code null} when the path must scatter.
     */
    public Integer routeSlot(String path) {
        return route(path).slot();
    }

    private int targetDepthFor(List<String> leading) {
        for (Rule rule : sortedRules) {
            List<String> prefix = rule.prefixKeys();
            if (prefix.size() > leading.size()) {
                continue;
            }
            boolean match = true;
            for (int i = 0; i < prefix.size(); i++) {
                if (!prefix.get(i).equals(leading.get(i))) {
                    match = false;
                    break;
                }
            }
            if (match) {
                return rule.depth();
            }
        }
        return defaultDepth;
    }

    private int hashSlot(List<String> keys, int depth) {
        long hash = FNV_OFFSET_BASIS;
        for (int i = 0; i < depth; i++) {
            if (i > 0) {
                hash ^= 0L;
                hash *= FNV_PRIME;
            }
            byte[] bytes = keys.get(i).getBytes(StandardCharsets.UTF_8);
            for (byte b : bytes) {
                hash ^= (b & 0xffL);
                hash *= FNV_PRIME;
            }
        }
        return (int) Long.remainderUnsigned(hash, Integer.toUnsignedLong(slotCount));
    }

    static List<String> extractLeadingKeys(String path) {
        List<String> keys = new ArrayList<>();
        int n = path.length();
        int i = 0;
        while (i < n) {
            int start = i;
            while (i < n && isSimpleKeyChar(path.charAt(i))) {
                i++;
            }
            if (i == start) {
                break;
            }
            keys.add(path.substring(start, i));
            if (i < n && path.charAt(i) == '.') {
                i++;
            } else {
                break;
            }
        }
        return keys;
    }

    private static boolean isSimpleKeyChar(char c) {
        return (c >= 'A' && c <= 'Z')
                || (c >= 'a' && c <= 'z')
                || (c >= '0' && c <= '9')
                || c == '_'
                || c == '-';
    }
}
