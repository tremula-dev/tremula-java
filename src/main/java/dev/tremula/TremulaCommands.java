package dev.tremula;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * All operations that the clients and what their {@code withIdentity} returns have in common.
 *
 * <p>Each of them sends its request with {@link #call(Request)}, so that an implementation can add something to all of them.
 */
public interface TremulaCommands {

    Object call(Request request);

    List<Object> pipeline(List<Request> requests);

    default Object call(String op) {
        return call(Request.of(op));
    }

    default Object call(String op, String path) {
        return call(Request.of(op, path));
    }

    default Object call(String op, String path, Object value) {
        return call(Request.of(op, path, value));
    }

    default Object call(String op, String path, Object value, Map<String, Object> opts) {
        return call(Request.of(op, path, value, opts));
    }

    default Object call(String op, byte[] planBytes, Object value, Map<String, Object> opts, List<?> params) {
        Map<String, Object> mergedOpts = opts;
        if (params != null) {
            mergedOpts = mergedOpts != null ? new LinkedHashMap<>(mergedOpts) : new LinkedHashMap<>();
            mergedOpts.put("params", new ArrayList<>(params));
        }
        return call(Request.ofPlan(op, planBytes, value, mergedOpts));
    }

    // --- Connection & Admin ---

    default Object ping() {
        return call(Request.of("ping"));
    }

    default Object ping(String message) {
        return call(Request.of("ping", null, message, null));
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> hello() {
        return (Map<String, Object>) call(Request.of("hello"));
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> info() {
        return (Map<String, Object>) call(Request.of("info"));
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> metrics() {
        return (Map<String, Object>) call(Request.of("metrics"));
    }

    default long dbsize() {
        return asLong(call(Request.of("dbsize")));
    }

    default boolean flush() {
        return flush(null);
    }

    default boolean flush(String consistency) {
        return asBool(call(Request.of("flush", null, null, consistencyOpts(consistency))));
    }

    default long save() {
        return save(false);
    }

    default long save(boolean all) {
        Map<String, Object> opts = all ? Map.of("all", Boolean.TRUE) : null;
        return asLong(call(Request.of("save", null, null, opts)));
    }

    default Long memoryUsage(String path) {
        Object res = call(Request.of("memory.usage", path));
        return res == null ? null : asLong(res);
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> memoryStats() {
        return (Map<String, Object>) call(Request.of("memory.stats"));
    }

    default List<Object> memoryTop() {
        return memoryTop(10L);
    }

    @SuppressWarnings("unchecked")
    default List<Object> memoryTop(long limit) {
        return (List<Object>) call(Request.of("memory.top", null, null, Map.of("limit", limit)));
    }

    default boolean shardSetDepth(String prefix, int depth) {
        return asBool(call(Request.of("shard.set_depth", prefix, (long) depth, null)));
    }

    default boolean shardDelDepth(String prefix) {
        return asBool(call(Request.of("shard.del_depth", prefix)));
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> shardRules() {
        return (Map<String, Object>) call(Request.of("shard.rules"));
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> shardRoute(String path) {
        return (Map<String, Object>) call(Request.of("shard.route", path));
    }

    @SuppressWarnings("unchecked")
    default List<Object> shardStats() {
        return (List<Object>) call(Request.of("shard.stats"));
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> clusterTopology() {
        return (Map<String, Object>) call(Request.of("cluster.topology"));
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> clusterDrain() {
        return clusterDrain(null);
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> clusterDrain(String node) {
        return (Map<String, Object>) call(Request.of("cluster.drain", null, node, null));
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> clusterUpgrade() {
        return (Map<String, Object>) call(Request.of("cluster.upgrade"));
    }

    // --- Tree ---

    default Object get(String path) {
        return get(path, (String) null);
    }

    default Object get(String path, String consistency) {
        return call(Request.of("get", path, null, consistencyOpts(consistency)));
    }

    default <T> T get(String path, Class<T> type) {
        return get(path, type, null);
    }

    default <T> T get(String path, Class<T> type, String consistency) {
        Objects.requireNonNull(type, "type");
        Object raw = get(path, consistency);
        if (raw == null) {
            return null;
        }
        return TremulaMapper.fromValue(raw, type);
    }

    default Object get(byte[] planBytes, List<?> params) {
        return get(planBytes, params, null);
    }

    default Object get(byte[] planBytes, List<?> params, String consistency) {
        return call("get", planBytes, null, consistencyOpts(consistency), params);
    }

    default <T> T get(byte[] planBytes, List<?> params, Class<T> type, String consistency) {
        Objects.requireNonNull(type, "type");
        Object raw = get(planBytes, params, consistency);
        return raw == null ? null : TremulaMapper.fromValue(raw, type);
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> getMeta(String path) {
        return getMeta(path, null);
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> getMeta(String path, String consistency) {
        return (Map<String, Object>) call(Request.of("get_meta", path, null, consistencyOpts(consistency)));
    }

    default boolean set(String path, Object value) {
        return set(path, value, null);
    }

    default boolean set(String path, Object value, SetOptions opts) {
        return asBool(call(Request.of("set", path, value, opts != null ? opts.toMap() : null)));
    }

    default boolean set(byte[] planBytes, Object value, List<?> params, SetOptions opts) {
        return asBool(call("set", planBytes, value, opts != null ? opts.toMap() : null, params));
    }

    default boolean setObject(String path, Object obj) {
        return setObject(path, obj, null);
    }

    default boolean setObject(String path, Object obj, SetOptions options) {
        return set(path, TremulaMapper.toValue(obj), options);
    }

    default boolean merge(String path, Object value) {
        return merge(path, value, null);
    }

    default boolean merge(String path, Object value, SetOptions opts) {
        return asBool(call(Request.of("merge", path, value, opts != null ? opts.toMap() : null)));
    }

    default boolean mergeObject(String path, Object obj) {
        return mergeObject(path, obj, null);
    }

    default boolean mergeObject(String path, Object obj, SetOptions options) {
        return merge(path, TremulaMapper.toValue(obj), options);
    }

    default long del(String path) {
        return del(path, null);
    }

    default long del(String path, String consistency) {
        return asLong(call(Request.of("del", path, null, consistencyOpts(consistency))));
    }

    default long del(byte[] planBytes, List<?> params, String consistency) {
        return asLong(call("del", planBytes, null, consistencyOpts(consistency), params));
    }

    default boolean exists(String path) {
        return exists(path, null);
    }

    default boolean exists(String path, String consistency) {
        return asBool(call(Request.of("exists", path, null, consistencyOpts(consistency))));
    }

    default boolean exists(byte[] planBytes, List<?> params) {
        return asBool(call("exists", planBytes, null, null, params));
    }

    default String type(String path) {
        return type(path, null);
    }

    default String type(String path, String consistency) {
        return (String) call(Request.of("type", path, null, consistencyOpts(consistency)));
    }

    default List<String> children() {
        return children(".", null);
    }

    default List<String> children(String path) {
        return children(path, null);
    }

    @SuppressWarnings("unchecked")
    default List<String> children(String path, String consistency) {
        List<Object> raw = (List<Object>) call(Request.of("children", path, null, consistencyOpts(consistency)));
        List<String> out = new ArrayList<>(raw.size());
        for (Object item : raw) {
            out.add((String) item);
        }
        return out;
    }

    default long incr(String path) {
        return incr(path, 1L, null);
    }

    default long incr(String path, long delta) {
        return incr(path, delta, null);
    }

    default long incr(String path, long delta, String consistency) {
        return asLong(call(Request.of("incr", path, delta == 1L ? null : delta, consistencyOpts(consistency))));
    }

    default long incr(byte[] planBytes, long delta, List<?> params, String consistency) {
        return asLong(call("incr", planBytes, delta == 1L ? null : delta, consistencyOpts(consistency), params));
    }

    default long decr(String path) {
        return decr(path, 1L, null);
    }

    default long decr(String path, long delta) {
        return decr(path, delta, null);
    }

    default long decr(String path, long delta, String consistency) {
        return asLong(call(Request.of("decr", path, delta == 1L ? null : delta, consistencyOpts(consistency))));
    }

    default double incrFloat(String path, double delta) {
        return incrFloat(path, delta, null);
    }

    default double incrFloat(String path, double delta, String consistency) {
        return asDouble(call(Request.of("incr_float", path, delta, consistencyOpts(consistency))));
    }

    default boolean toggle(String path) {
        return toggle(path, null);
    }

    default boolean toggle(String path, String consistency) {
        return asBool(call(Request.of("toggle", path, null, consistencyOpts(consistency))));
    }

    default boolean expire(String path, long ttlMs) {
        return asBool(call(Request.of("expire", path, null, Map.of("ttl_ms", ttlMs))));
    }

    default boolean expire(String path, SetOptions opts) {
        return asBool(call(Request.of("expire", path, null, opts != null ? opts.toMap() : null)));
    }

    default boolean persist(String path) {
        return persist(path, null);
    }

    default boolean persist(String path, String consistency) {
        return asBool(call(Request.of("persist", path, null, consistencyOpts(consistency))));
    }

    default boolean touch(String path) {
        return touch(path, null);
    }

    default boolean touch(String path, String consistency) {
        return asBool(call(Request.of("touch", path, null, consistencyOpts(consistency))));
    }

    default long pttl(String path) {
        return pttl(path, null);
    }

    default long pttl(String path, String consistency) {
        return asLong(call(Request.of("pttl", path, null, consistencyOpts(consistency))));
    }

    default long ttl(String path) {
        return ttl(path, null);
    }

    default long ttl(String path, String consistency) {
        long ms = pttl(path, consistency);
        return ms < 0L ? ms : (ms + 500L) / 1000L;
    }

    default Map<String, Object> batch(List<Request> ops) {
        return batch(ops, null, null, null);
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> batch(List<Request> ops, List<Map<String, Object>> guards, String path, String consistency) {
        List<Object> encodedOps = new ArrayList<>(ops.size());
        for (Request op : ops) {
            encodedOps.add(op.toCborList());
        }
        Map<String, Object> opts = new LinkedHashMap<>();
        if (consistency != null) {
            opts.put("consistency", consistency);
        }
        if (guards != null && !guards.isEmpty()) {
            opts.put("guards", new ArrayList<>(guards));
        }
        return (Map<String, Object>) call(Request.of("batch", path, encodedOps, opts.isEmpty() ? null : opts));
    }

    // --- Leases ---

    default Map<String, Object> leaseAcquire(String path, long ttlMs, String owner) {
        return leaseAcquire(path, ttlMs, owner, null);
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> leaseAcquire(String path, long ttlMs, String owner, String consistency) {
        Map<String, Object> opts = new LinkedHashMap<>();
        opts.put("ttl_ms", ttlMs);
        if (consistency != null) {
            opts.put("consistency", consistency);
        }
        return (Map<String, Object>) call(Request.of("lease.acquire", path, owner, opts));
    }

    default Map<String, Object> leaseRenew(String path, long fence, long ttlMs) {
        return leaseRenew(path, fence, ttlMs, null);
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> leaseRenew(String path, long fence, long ttlMs, String consistency) {
        Map<String, Object> opts = new LinkedHashMap<>();
        opts.put("ttl_ms", ttlMs);
        if (consistency != null) {
            opts.put("consistency", consistency);
        }
        return (Map<String, Object>) call(Request.of("lease.renew", path, fence, opts));
    }

    default boolean leaseRelease(String path, long fence) {
        return leaseRelease(path, fence, null);
    }

    default boolean leaseRelease(String path, long fence, String consistency) {
        return asBool(call(Request.of("lease.release", path, fence, consistencyOpts(consistency))));
    }

    // --- Lists ---

    default long listPush(String path, List<?> values) {
        return listPush(path, values, false);
    }

    default long listPush(String path, List<?> values, boolean left) {
        return listPush(path, values, left, null);
    }

    default long listPush(String path, List<?> values, boolean left, String consistency) {
        Map<String, Object> opts = left ? Map.of("left", Boolean.TRUE) : null;
        return asLong(call(Request.of("list.push", path, new ArrayList<>(values), withConsistency(opts, consistency))));
    }

    default Object listPop(String path) {
        return listPop(path, false);
    }

    default Object listPop(String path, boolean left) {
        return listPop(path, left, null);
    }

    default Object listPop(String path, boolean left, String consistency) {
        Map<String, Object> opts = left ? Map.of("left", Boolean.TRUE) : null;
        return call(Request.of("list.pop", path, null, withConsistency(opts, consistency)));
    }

    default List<Object> listRange(String path) {
        return listRange(path, 0L, -1L);
    }

    default List<Object> listRange(String path, long start, long stop) {
        return listRange(path, start, stop, null);
    }

    @SuppressWarnings("unchecked")
    default List<Object> listRange(String path, long start, long stop, String consistency) {
        Map<String, Object> opts = new LinkedHashMap<>();
        opts.put("start", start);
        opts.put("stop", stop);
        return (List<Object>) call(Request.of("list.range", path, null, withConsistency(opts, consistency)));
    }

    default long listLen(String path) {
        return listLen(path, null);
    }

    default long listLen(String path, String consistency) {
        return asLong(call(Request.of("list.len", path, null, consistencyOpts(consistency))));
    }

    // --- Sets ---

    default long setAdd(String path, Collection<?> members) {
        return setAdd(path, members, null);
    }

    default long setAdd(String path, Collection<?> members, String consistency) {
        return asLong(call(Request.of("set.add", path, new ArrayList<>(members), consistencyOpts(consistency))));
    }

    default long setRem(String path, Collection<?> members) {
        return setRem(path, members, null);
    }

    default long setRem(String path, Collection<?> members, String consistency) {
        return asLong(call(Request.of("set.rem", path, new ArrayList<>(members), consistencyOpts(consistency))));
    }

    default Set<Object> setMembers(String path) {
        return setMembers(path, null);
    }

    @SuppressWarnings("unchecked")
    default Set<Object> setMembers(String path, String consistency) {
        Object res = call(Request.of("set.members", path, null, consistencyOpts(consistency)));
        if (res instanceof Set<?> set) {
            return (Set<Object>) set;
        }
        if (res instanceof List<?> list) {
            return new LinkedHashSet<>(list);
        }
        throw new ProtocolException("Unexpected set.members result: " + res);
    }

    default boolean setIsMember(String path, Object member) {
        return setIsMember(path, member, null);
    }

    default boolean setIsMember(String path, Object member, String consistency) {
        return asBool(call(Request.of("set.is_member", path, member, consistencyOpts(consistency))));
    }

    default long setCard(String path) {
        return setCard(path, null);
    }

    default long setCard(String path, String consistency) {
        return asLong(call(Request.of("set.card", path, null, consistencyOpts(consistency))));
    }

    // --- Sorted Sets ---

    default long zsetAdd(String path, Object member, double score) {
        return zsetAdd(path, member, score, null);
    }

    default long zsetAdd(String path, Object member, double score, String consistency) {
        List<Object> entry = new ArrayList<>(2);
        entry.add(member);
        entry.add(score);
        List<Object> entries = List.of(entry);
        return asLong(call(Request.of("zset.add", path, entries, consistencyOpts(consistency))));
    }

    default long zsetAdd(String path, List<List<Object>> entries) {
        return zsetAdd(path, entries, null);
    }

    default long zsetAdd(String path, List<List<Object>> entries, String consistency) {
        List<Object> pairs = new ArrayList<>(entries.size());
        for (List<Object> entry : entries) {
            List<Object> pair = new ArrayList<>(2);
            pair.add(entry.get(0));
            pair.add(((Number) entry.get(1)).doubleValue());
            pairs.add(pair);
        }
        return asLong(call(Request.of("zset.add", path, pairs, consistencyOpts(consistency))));
    }

    default long zsetRem(String path, Collection<?> members) {
        return zsetRem(path, members, null);
    }

    default long zsetRem(String path, Collection<?> members, String consistency) {
        return asLong(call(Request.of("zset.rem", path, new ArrayList<>(members), consistencyOpts(consistency))));
    }

    default Double zsetScore(String path, Object member) {
        return zsetScore(path, member, null);
    }

    default Double zsetScore(String path, Object member, String consistency) {
        Object res = call(Request.of("zset.score", path, member, consistencyOpts(consistency)));
        return res == null ? null : asDouble(res);
    }

    default Long zsetRank(String path, Object member) {
        return zsetRank(path, member, false);
    }

    default Long zsetRank(String path, Object member, boolean reverse) {
        return zsetRank(path, member, reverse, null);
    }

    default Long zsetRank(String path, Object member, boolean reverse, String consistency) {
        Object res = call(Request.of("zset.rank", path, member, withConsistency(Map.of("reverse", reverse), consistency)));
        return res == null ? null : asLong(res);
    }

    default List<Object> zsetRange(String path) {
        return zsetRange(path, 0L, -1L, false, null);
    }

    default List<Object> zsetRange(String path, long start, long stop, boolean reverse) {
        return zsetRange(path, start, stop, reverse, null);
    }

    @SuppressWarnings("unchecked")
    default List<Object> zsetRange(String path, long start, long stop, boolean reverse, String consistency) {
        Map<String, Object> opts = new LinkedHashMap<>();
        opts.put("start", start);
        opts.put("stop", stop);
        opts.put("reverse", reverse);
        if (consistency != null) {
            opts.put("consistency", consistency);
        }
        return (List<Object>) call(Request.of("zset.range", path, null, opts));
    }

    default List<Object> zsetRangeByScore(String path, Double min, Double max, Long limit, boolean reverse) {
        return zsetRangeByScore(path, min, max, limit, reverse, null);
    }

    @SuppressWarnings("unchecked")
    default List<Object> zsetRangeByScore(String path, Double min, Double max, Long limit, boolean reverse, String consistency) {
        Map<String, Object> opts = new LinkedHashMap<>();
        if (min != null) {
            opts.put("min", min);
        }
        if (max != null) {
            opts.put("max", max);
        }
        if (limit != null) {
            opts.put("limit", limit);
        }
        if (reverse) {
            opts.put("reverse", Boolean.TRUE);
        }
        return (List<Object>) call(Request.of("zset.range_by_score", path, null, withConsistency(opts, consistency)));
    }

    default double zsetIncr(String path, Object member, double delta) {
        return zsetIncr(path, member, delta, null);
    }

    default double zsetIncr(String path, Object member, double delta, String consistency) {
        return asDouble(call(Request.of("zset.incr", path, member, withConsistency(Map.of("delta", delta), consistency))));
    }

    default long zsetCard(String path) {
        return zsetCard(path, null);
    }

    default long zsetCard(String path, String consistency) {
        return asLong(call(Request.of("zset.card", path, null, consistencyOpts(consistency))));
    }

    default List<Object> zsetPopMin(String path) {
        return zsetPopMin(path, 1L);
    }

    default List<Object> zsetPopMin(String path, long count) {
        return zsetPopMin(path, count, null);
    }

    @SuppressWarnings("unchecked")
    default List<Object> zsetPopMin(String path, long count, String consistency) {
        return (List<Object>) call(Request.of("zset.pop_min", path, null, withConsistency(Map.of("count", count), consistency)));
    }

    default List<Object> zsetPopMax(String path) {
        return zsetPopMax(path, 1L);
    }

    default List<Object> zsetPopMax(String path, long count) {
        return zsetPopMax(path, count, null);
    }

    @SuppressWarnings("unchecked")
    default List<Object> zsetPopMax(String path, long count, String consistency) {
        return (List<Object>) call(Request.of("zset.pop_max", path, null, withConsistency(Map.of("count", count), consistency)));
    }

    // --- Streams ---

    default String streamAdd(String path, Object payload) {
        return streamAdd(path, payload, null, null, null, null);
    }

    default String streamAdd(String path, Object payload, Long maxLen, Long maxAgeMs, String id) {
        return streamAdd(path, payload, maxLen, maxAgeMs, id, null);
    }

    default String streamAdd(String path, Object payload, Long maxLen, Long maxAgeMs, String id, String consistency) {
        Map<String, Object> opts = new LinkedHashMap<>();
        if (maxLen != null) {
            opts.put("max_len", maxLen);
        }
        if (maxAgeMs != null) {
            opts.put("max_age_ms", maxAgeMs);
        }
        if (id != null) {
            opts.put("id", id);
        }
        if (consistency != null) {
            opts.put("consistency", consistency);
        }
        return (String) call(Request.of("stream.add", path, payload, opts.isEmpty() ? null : opts));
    }

    default List<Object> streamRange(String path) {
        return streamRange(path, "-", "+", null, null);
    }

    default List<Object> streamRange(String path, String start, String stop, Long count) {
        return streamRange(path, start, stop, count, null);
    }

    @SuppressWarnings("unchecked")
    default List<Object> streamRange(String path, String start, String stop, Long count, String consistency) {
        Map<String, Object> opts = new LinkedHashMap<>();
        opts.put("start", start != null ? start : "-");
        opts.put("end", stop != null ? stop : "+");
        if (count != null) {
            opts.put("count", count);
        }
        if (consistency != null) {
            opts.put("consistency", consistency);
        }
        return (List<Object>) call(Request.of("stream.range", path, null, opts));
    }

    default long streamLen(String path) {
        return streamLen(path, null);
    }

    default long streamLen(String path, String consistency) {
        return asLong(call(Request.of("stream.len", path, null, consistencyOpts(consistency))));
    }

    default long streamTrim(String path, Long maxLen, Long maxAgeMs) {
        return streamTrim(path, maxLen, maxAgeMs, null);
    }

    default long streamTrim(String path, Long maxLen, Long maxAgeMs, String consistency) {
        Map<String, Object> opts = new LinkedHashMap<>();
        if (maxLen != null) {
            opts.put("max_len", maxLen);
        }
        if (maxAgeMs != null) {
            opts.put("max_age_ms", maxAgeMs);
        }
        return asLong(call(Request.of("stream.trim", path, null, withConsistency(opts, consistency))));
    }

    default boolean streamGroupCreate(String path, String group) {
        return streamGroupCreate(path, group, "$", true);
    }

    default boolean streamGroupCreate(String path, String group, String start, boolean mkstream) {
        return streamGroupCreate(path, group, start, mkstream, null);
    }

    default boolean streamGroupCreate(String path, String group, String start, boolean mkstream, String consistency) {
        Map<String, Object> opts = new LinkedHashMap<>();
        opts.put("group", group);
        opts.put("start", start != null ? start : "$");
        if (!mkstream) {
            opts.put("mkstream", Boolean.FALSE);
        }
        return asBool(call(Request.of("stream.group.create", path, null, withConsistency(opts, consistency))));
    }

    default List<Object> streamGroupRead(String path, String group, String consumer) {
        return streamGroupRead(path, group, consumer, 10L);
    }

    default List<Object> streamGroupRead(String path, String group, String consumer, long count) {
        return streamGroupRead(path, group, consumer, count, null);
    }

    @SuppressWarnings("unchecked")
    default List<Object> streamGroupRead(String path, String group, String consumer, long count, String consistency) {
        Map<String, Object> opts = new LinkedHashMap<>();
        opts.put("group", group);
        opts.put("consumer", consumer);
        opts.put("count", count);
        return (List<Object>) call(Request.of("stream.group.read", path, null, withConsistency(opts, consistency)));
    }

    default long streamGroupAck(String path, String group, List<String> ids) {
        return streamGroupAck(path, group, ids, null);
    }

    default long streamGroupAck(String path, String group, List<String> ids, String consistency) {
        return asLong(call(Request.of("stream.group.ack", path, new ArrayList<>(ids), withConsistency(Map.of("group", group), consistency))));
    }

    default List<Object> streamGroupPending(String path, String group) {
        return streamGroupPending(path, group, null);
    }

    default List<Object> streamGroupPending(String path, String group, String consumer) {
        return streamGroupPending(path, group, consumer, null);
    }

    @SuppressWarnings("unchecked")
    default List<Object> streamGroupPending(String path, String group, String consumer, String consistency) {
        Map<String, Object> opts = new LinkedHashMap<>();
        opts.put("group", group);
        if (consumer != null) {
            opts.put("consumer", consumer);
        }
        return (List<Object>) call(Request.of("stream.group.pending", path, null, withConsistency(opts, consistency)));
    }

    // --- Bloom, HLL, Time Series, Bitmaps ---

    default long bloomAdd(String path, Object item) {
        return bloomAdd(path, List.of(item), null, null);
    }

    default long bloomAdd(String path, Collection<?> items) {
        return bloomAdd(path, items, null, null);
    }

    default long bloomAdd(String path, Collection<?> items, Long capacity, Double errorRate) {
        return bloomAdd(path, items, capacity, errorRate, null);
    }

    default long bloomAdd(String path, Collection<?> items, Long capacity, Double errorRate, String consistency) {
        Map<String, Object> opts = new LinkedHashMap<>();
        if (capacity != null) {
            opts.put("capacity", capacity);
        }
        if (errorRate != null) {
            opts.put("error_rate", errorRate);
        }
        return asLong(call(Request.of("bloom.add", path, new ArrayList<>(items), withConsistency(opts, consistency))));
    }

    default boolean bloomExists(String path, Object item) {
        return bloomExists(path, item, null);
    }

    default boolean bloomExists(String path, Object item, String consistency) {
        return asBool(call(Request.of("bloom.exists", path, item, consistencyOpts(consistency))));
    }

    default Map<String, Object> bloomInfo(String path) {
        return bloomInfo(path, null);
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> bloomInfo(String path, String consistency) {
        return (Map<String, Object>) call(Request.of("bloom.info", path, null, consistencyOpts(consistency)));
    }

    default boolean hllAdd(String path, Collection<?> items) {
        return hllAdd(path, items, null);
    }

    default boolean hllAdd(String path, Collection<?> items, String consistency) {
        return asBool(call(Request.of("hll.add", path, new ArrayList<>(items), consistencyOpts(consistency))));
    }

    default long hllCount(String path) {
        return hllCount(path, null);
    }

    default long hllCount(String path, String consistency) {
        return asLong(call(Request.of("hll.count", path, null, consistencyOpts(consistency))));
    }

    default long hllMerge(String destPath, List<String> sources) {
        return hllMerge(destPath, sources, null);
    }

    default long hllMerge(String destPath, List<String> sources, String consistency) {
        return asLong(call(Request.of("hll.merge", destPath, null, withConsistency(Map.of("sources", new ArrayList<>(sources)), consistency))));
    }

    default List<Object> tsAdd(String path, double value) {
        return tsAdd(path, value, null, null, null);
    }

    default List<Object> tsAdd(String path, double value, Long timestampMs, Long maxLen, Long maxAgeMs) {
        return tsAdd(path, value, timestampMs, maxLen, maxAgeMs, null);
    }

    @SuppressWarnings("unchecked")
    default List<Object> tsAdd(String path, double value, Long timestampMs, Long maxLen, Long maxAgeMs, String consistency) {
        Map<String, Object> opts = new LinkedHashMap<>();
        if (timestampMs != null) {
            opts.put("timestamp_ms", timestampMs);
        }
        if (maxLen != null) {
            opts.put("max_len", maxLen);
        }
        if (maxAgeMs != null) {
            opts.put("max_age_ms", maxAgeMs);
        }
        return (List<Object>) call(Request.of("ts.add", path, value, withConsistency(opts, consistency)));
    }

    default List<Object> tsRange(String path, Long fromMs, Long toMs) {
        return tsRange(path, fromMs, toMs, null);
    }

    @SuppressWarnings("unchecked")
    default List<Object> tsRange(String path, Long fromMs, Long toMs, String consistency) {
        Map<String, Object> opts = new LinkedHashMap<>();
        if (fromMs != null) {
            opts.put("from_ms", fromMs);
        }
        if (toMs != null) {
            opts.put("to_ms", toMs);
        }
        return (List<Object>) call(Request.of("ts.range", path, null, withConsistency(opts, consistency)));
    }

    default List<Object> tsLatest(String path) {
        return tsLatest(path, null);
    }

    @SuppressWarnings("unchecked")
    default List<Object> tsLatest(String path, String consistency) {
        return (List<Object>) call(Request.of("ts.latest", path, null, consistencyOpts(consistency)));
    }

    default List<Object> tsAggregate(String path, String agg, long bucketMs) {
        return tsAggregate(path, agg, bucketMs, null, null);
    }

    default List<Object> tsAggregate(String path, String agg, long bucketMs, Long fromMs, Long toMs) {
        return tsAggregate(path, agg, bucketMs, fromMs, toMs, null);
    }

    @SuppressWarnings("unchecked")
    default List<Object> tsAggregate(String path, String agg, long bucketMs, Long fromMs, Long toMs, String consistency) {
        Map<String, Object> opts = new LinkedHashMap<>();
        if (agg != null) {
            opts.put("agg", agg);
        }
        opts.put("bucket_ms", bucketMs);
        if (fromMs != null) {
            opts.put("from_ms", fromMs);
        }
        if (toMs != null) {
            opts.put("to_ms", toMs);
        }
        return (List<Object>) call(Request.of("ts.aggregate", path, null, withConsistency(opts, consistency)));
    }

    default long tsLen(String path) {
        return tsLen(path, null);
    }

    default long tsLen(String path, String consistency) {
        return asLong(call(Request.of("ts.len", path, null, consistencyOpts(consistency))));
    }

    default long bitGet(String path, long offset) {
        return bitGet(path, offset, null);
    }

    default long bitGet(String path, long offset, String consistency) {
        return asLong(call(Request.of("bit.get", path, null, withConsistency(Map.of("offset", offset), consistency))));
    }

    default long bitSet(String path, long offset, long value) {
        return bitSet(path, offset, value, null);
    }

    default long bitSet(String path, long offset, long value, String consistency) {
        return asLong(call(Request.of("bit.set", path, value, withConsistency(Map.of("offset", offset), consistency))));
    }

    default long bitCount(String path) {
        return bitCount(path, null, null);
    }

    default long bitCount(String path, Long start, Long end) {
        return bitCount(path, start, end, null);
    }

    default long bitCount(String path, Long start, Long end, String consistency) {
        Map<String, Object> opts = new LinkedHashMap<>();
        if (start != null) {
            opts.put("start", start);
        }
        if (end != null) {
            opts.put("end", end);
        }
        return asLong(call(Request.of("bit.count", path, null, withConsistency(opts, consistency))));
    }

    default long bitOp(String destPath, String op, List<String> sources) {
        return bitOp(destPath, op, sources, null);
    }

    default long bitOp(String destPath, String op, List<String> sources, String consistency) {
        Map<String, Object> opts = new LinkedHashMap<>();
        opts.put("op", op);
        opts.put("sources", new ArrayList<>(sources));
        return asLong(call(Request.of("bit.op", destPath, null, withConsistency(opts, consistency))));
    }

    // --- Secondary Indexes ---

    @SuppressWarnings("unchecked")
    default Map<String, Object> indexCreate(String name, String prefix, String field) {
        Map<String, Object> opts = new LinkedHashMap<>();
        opts.put("name", name);
        opts.put("field", field);
        return (Map<String, Object>) call(Request.of("index.create", prefix, null, opts));
    }

    default boolean indexDrop(String name) {
        return asBool(call(Request.of("index.drop", null, null, Map.of("name", name))));
    }

    @SuppressWarnings("unchecked")
    default List<Object> indexList() {
        return (List<Object>) call(Request.of("index.list"));
    }

    default Object indexQuery(String name, Object value) {
        return indexQuery(name, value, false);
    }

    default Object indexQuery(String name, Object value, boolean includeValues) {
        return indexQuery(name, value, includeValues, null);
    }

    default Object indexQuery(String name, Object value, boolean includeValues, String consistency) {
        Map<String, Object> opts = new LinkedHashMap<>();
        opts.put("name", name);
        if (includeValues) {
            opts.put("include_values", Boolean.TRUE);
        }
        return call(Request.of("index.query", null, value, withConsistency(opts, consistency)));
    }

    // --- Objects ---

    default Object callMethod(String path) {
        return callMethod(path, null, null);
    }

    default Object callMethod(String path, Map<String, ?> arguments) {
        return callMethod(path, arguments, null);
    }

    /**
     * Has an object do something (see {@code guides/OBJECTS.md} of the server). {@code path} ends with the name of the
     * method. Unless {@code consistency} says something else, this waits until the effects are durable.
     *
     * @throws TremulaClientException with the code {@code REFUSED} if the method returned an error. Nothing has changed then.
     */
    default Object callMethod(String path, Map<String, ?> arguments, String consistency) {
        Objects.requireNonNull(path, "path");
        return call(Request.of("call", path, arguments, consistencyOpts(consistency)));
    }

    default Map<String, Object> gateCheck() {
        return gateCheck(".", 20);
    }

    default Map<String, Object> gateCheck(String path) {
        return gateCheck(path, 20);
    }

    /**
     * Asks the gates whether what is at {@code path} already would be accepted. Changes nothing. The result describes up
     * to {@code examples} problems.
     */
    @SuppressWarnings("unchecked")
    default Map<String, Object> gateCheck(String path, int examples) {
        return (Map<String, Object>) call(Request.of("gate.check", path, null, Map.of("examples", (long) examples)));
    }

    // --- Plugins ---

    /**
     * Uploads a component or its settings. Returns the hash that {@link PluginOptions} need.
     */
    default String pluginPut(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes");
        return (String) ((Map<?, ?>) call(Request.of("plugin.put", null, bytes))).get("digest");
    }

    default Map<String, Object> pluginAttach(String pattern, String name) {
        return pluginAttach(pattern, name, null);
    }

    /**
     * Attaches a component to the objects at {@code pattern}, or replaces the one with the same pattern and name. Without a
     * component in the options, everything that isn't given stays as it is.
     *
     * <p>Returns once all nodes use it, which can take more than 30 seconds. If it validates changes, everything that is
     * there already is checked first. See {@code guides/GATES.md} of the server for what the result has.
     *
     * @throws TremulaClientException with the code {@code INVALIDDATA} if any of that is refused. Nothing has changed then.
     *                                {@link PluginOptions.Builder#force(boolean)} prevents this.
     */
    @SuppressWarnings("unchecked")
    default Map<String, Object> pluginAttach(String pattern, String name, PluginOptions options) {
        Map<String, Object> opts = pluginOpts(pattern, name);
        if (options != null) {
            opts.putAll(options.toMap());
        }
        return (Map<String, Object>) call(Request.of("plugin.attach", null, null, opts));
    }

    default Map<String, Object> pluginRollBack(String pattern, String name) {
        return pluginRollBack(pattern, name, false);
    }

    /**
     * Goes back to the version of a plugin that was there before. Doing it twice leads back, so the cluster client doesn't
     * repeat this by itself after a lost connection. {@link #pluginList()} tells whether it has happened.
     */
    @SuppressWarnings("unchecked")
    default Map<String, Object> pluginRollBack(String pattern, String name, boolean force) {
        Map<String, Object> opts = pluginOpts(pattern, name);
        opts.put("former", Boolean.TRUE);
        if (force) {
            opts.put("force", Boolean.TRUE);
        }
        return (Map<String, Object>) call(Request.of("plugin.attach", null, null, opts));
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> pluginDetach(String pattern, String name) {
        return (Map<String, Object>) call(Request.of("plugin.detach", null, null, pluginOpts(pattern, name)));
    }

    /**
     * What is attached, and which nodes can use it.
     */
    @SuppressWarnings("unchecked")
    default Map<String, Object> pluginList() {
        return (Map<String, Object>) call(Request.of("plugin.list"));
    }

    /**
     * Deletes components and settings that aren't attached, and weren't until the last change. Returns their hashes.
     */
    default List<String> pluginPrune() {
        List<String> deleted = new ArrayList<>();
        for (Object digest : (List<?>) ((Map<?, ?>) call(Request.of("plugin.prune"))).get("deleted")) {
            deleted.add((String) digest);
        }
        return deleted;
    }

    private static Map<String, Object> pluginOpts(String pattern, String name) {
        Map<String, Object> opts = new LinkedHashMap<>();
        opts.put("pattern", Objects.requireNonNull(pattern, "pattern"));
        opts.put("name", Objects.requireNonNull(name, "name"));
        return opts;
    }

    private static Map<String, Object> consistencyOpts(String consistency) {
        return consistency != null ? Map.of("consistency", consistency) : null;
    }

    private static Map<String, Object> withConsistency(Map<String, Object> opts, String consistency) {
        if (consistency == null) {
            return opts;
        }
        Map<String, Object> merged = opts != null ? new LinkedHashMap<>(opts) : new LinkedHashMap<>();
        merged.put("consistency", consistency);
        return merged;
    }

    private static boolean asBool(Object value) {
        return Boolean.TRUE.equals(value);
    }

    private static long asLong(Object value) {
        return ((Number) value).longValue();
    }

    private static double asDouble(Object value) {
        return ((Number) value).doubleValue();
    }
}
