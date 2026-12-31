package dev.tremula;

import javax.net.ssl.SSLContext;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.Function;

/**
 * Topology-aware cluster client for Tremula.
 *
 * <p>Routes writes directly to slot primaries, eventual reads to primaries or in-sync replicas,
 * enforces 1,500 ms read-your-writes stickiness per slot, attaches per-slot {@code write_id}s
 * for idempotent retries across {@code TRYAGAIN} and connection failures, and fans out
 * multi-slot {@link #pipeline(List)} calls in parallel while preserving slot ordering.
 */
public final class TremulaClusterClient implements TremulaOperations {
    public static final long READ_YOUR_WRITES_MS = 1_500L;
    private static final int READ_ATTEMPTS = 8;
    private static final long PATIENCE_MS = 30L;
    private static final long WATCH_MS = 10L;
    private static final long MAX_REFRESH_BACKOFF_MS = 1_000L;
    private static final long AVOID_MS = 1_000L;
    private static final long HEDGE_MS = 25L;
    private static final Duration TOPOLOGY_TIMEOUT = Duration.ofSeconds(5);

    private static final Set<String> WRITE_OPS = Set.of(
            "set", "merge", "del", "incr", "decr", "incr_float", "toggle",
            "expire", "persist", "touch", "batch", "flush",
            "lease.acquire", "lease.renew", "lease.release",
            "list.push", "list.pop",
            "set.add", "set.rem",
            "stream.add", "stream.trim", "stream.group.create", "stream.group.read", "stream.group.ack",
            "zset.add", "zset.rem", "zset.incr", "zset.pop_min", "zset.pop_max",
            "bloom.add", "hll.add", "hll.merge", "ts.add", "bit.set", "bit.op",
            "call"
    );

    public record HostPort(String host, int port) {
        public HostPort {
            Objects.requireNonNull(host, "host");
            if (port < 1 || port > 65_535) {
                throw new IllegalArgumentException("Invalid port: " + port);
            }
        }
    }

    public record NodeInfo(
            String id,
            String name,
            String host,
            int port,
            boolean leaving,
            boolean suspended,
            String version,
            String tlsName
    ) {
        @SuppressWarnings("unchecked")
        static NodeInfo fromMap(String id, Map<String, Object> map) {
            String name = (String) map.getOrDefault("name", id);
            String host = (String) map.get("host");
            int port = ((Number) map.get("port")).intValue();
            boolean leaving = Boolean.TRUE.equals(map.get("leaving"));
            boolean suspended = Boolean.TRUE.equals(map.get("suspended"));
            String version = (String) map.getOrDefault("version", "");
            String tlsName = (String) map.get("tls_name");
            return new NodeInfo(id, name, host, port, leaving, suspended, version, tlsName);
        }
    }

    private record Placement(String primary, List<String> copies) {
    }

    private static final class TopologySnapshot {
        final long epoch;
        final ShardRouter router;
        final Map<String, NodeInfo> nodes;
        final List<NodeInfo> nodeList;
        final List<Placement> slots;
        final AtomicLongArray written;

        TopologySnapshot(long epoch, ShardRouter router, Map<String, NodeInfo> nodes,
                         List<Placement> slots, AtomicLongArray existingWritten) {
            this.epoch = epoch;
            this.router = router;
            this.nodes = Collections.unmodifiableMap(nodes);
            this.nodeList = List.copyOf(nodes.values());
            this.slots = List.copyOf(slots);
            if (existingWritten != null && existingWritten.length() == slots.size()) {
                this.written = existingWritten;
            } else {
                this.written = new AtomicLongArray(slots.size());
                for (int i = 0; i < slots.size(); i++) {
                    this.written.set(i, Long.MIN_VALUE / 2);
                }
            }
        }

        void markWritten(int slot, long nowMs) {
            if (slot >= 0 && slot < written.length()) {
                written.set(slot, nowMs);
            }
        }

        long lastWritten(int slot) {
            if (slot < 0 || slot >= written.length()) {
                return Long.MIN_VALUE / 2;
            }
            return written.get(slot);
        }
    }

    private final List<HostPort> seeds;
    private final Duration writeTimeout;
    private final PeerPool peers;
    private final String sessionPrefix = WriteIds.randomSession();
    private final ConcurrentHashMap<Integer, WriteIds> slotWriteIds = new ConcurrentHashMap<>();
    private final WriteIds nilWriteIds = new WriteIds(sessionPrefix + ".all");

    private volatile TopologySnapshot snapshot;
    private final ConcurrentHashMap<String, Long> failedNodes = new ConcurrentHashMap<>();
    private final Object refreshLock = new Object();
    private CompletableFuture<Void> activeRefresh = null;

    private static final class InFlight {
        final long since;

        InFlight(long since) {
            this.since = since;
        }
    }

    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final Set<InFlight> inFlightEntries = ConcurrentHashMap.newKeySet();
    private final AtomicInteger inFlightCount = new AtomicInteger(0);
    private final AtomicBoolean watching = new AtomicBoolean(false);

    private final ExecutorService executor;
    private static final AtomicInteger CLUSTER_COUNTER = new AtomicInteger(0);

    private TremulaClusterClient(Builder builder) {
        if (builder.seeds.isEmpty()) {
            throw new IllegalArgumentException("TremulaClusterClient requires at least one seed address");
        }
        this.seeds = List.copyOf(builder.seeds);
        this.writeTimeout = builder.writeTimeout;
        this.peers = new PeerPool(builder.token, builder.tls, builder.sslContext, builder.connectTimeout);
        this.snapshot = new TopologySnapshot(0L, new ShardRouter(1), Map.of(), List.of(), null);
        int cid = CLUSTER_COUNTER.incrementAndGet();
        AtomicInteger threadNum = new AtomicInteger(0);
        this.executor = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "tremula-cluster-" + cid + "-" + threadNum.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
        try {
            refresh();
        } catch (RuntimeException ex) {
            close();
            throw ex;
        }
    }

    public static TremulaClusterClient connect(String host, int port) {
        return builder().addSeed(host, port).build();
    }

    public static TremulaClusterClient connect(List<HostPort> seeds) {
        return builder().seeds(seeds).build();
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * This client on behalf of somebody who uses the application. See {@link TremulaClient#withIdentity(Object)}.
     */
    public IdentifiedClusterClient withIdentity(Object identity) {
        return new IdentifiedClusterClient(this, identity);
    }

    public long getEpoch() {
        return snapshot.epoch;
    }

    public ShardRouter getRouter() {
        return snapshot.router;
    }

    public List<NodeInfo> getNodes() {
        return snapshot.nodeList;
    }

    public boolean isClosed() {
        return closed.get();
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            peers.closeAll();
            executor.shutdownNow();
        }
    }

    // --- Topology Discovery & Refresh ---

    @SuppressWarnings("unchecked")
    public void refresh() {
        TopologySnapshot snap = snapshot;
        long now = monotonicMs();

        List<NodeInfo> shuffled = new ArrayList<>(snap.nodeList);
        Collections.shuffle(shuffled, ThreadLocalRandom.current());
        List<NodeInfo> candidates = new ArrayList<>(shuffled.size() + seeds.size());
        List<NodeInfo> avoided = new ArrayList<>();
        for (NodeInfo node : shuffled) {
            if (avoid(node.id(), now)) {
                avoided.add(node);
            } else {
                candidates.add(node);
            }
        }
        candidates.addAll(avoided);
        for (HostPort seed : seeds) {
            candidates.add(new NodeInfo("seed " + seed.host() + ":" + seed.port(), seed.host(), seed.host(), seed.port(), false, false, "", null));
        }

        BlockingQueue<Object> replies = new LinkedBlockingQueue<>();
        int nextCandidate = 0;
        int waiting = 0;
        Throwable lastError = null;

        while (nextCandidate < candidates.size() || waiting > 0) {
            if (nextCandidate < candidates.size()) {
                NodeInfo node = candidates.get(nextCandidate++);
                waiting++;
                executor.execute(() -> {
                    try {
                        Object topo = peers.get(node).call(Request.of("cluster.topology"), false, TOPOLOGY_TIMEOUT);
                        replies.offer(topo != null ? topo : new TremulaException("Empty topology response"));
                    } catch (Throwable t) {
                        replies.offer(t);
                    }
                });
            }
            long waitMs = (nextCandidate < candidates.size()) ? HEDGE_MS : TOPOLOGY_TIMEOUT.toMillis();
            try {
                Object reply = replies.poll(waitMs, TimeUnit.MILLISECONDS);
                if (reply == null) {
                    if (nextCandidate >= candidates.size()) {
                        break;
                    }
                    continue;
                }
                waiting--;
                if (reply instanceof Map<?, ?> map) {
                    applyTopology((Map<String, Object>) map);
                    return;
                }
                if (reply instanceof Throwable t) {
                    lastError = t;
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new TremulaException("Interrupted while refreshing cluster topology", ex);
            }
        }

        if (lastError instanceof RuntimeException re) {
            throw re;
        }
        throw new TremulaException("Unable to reach any cluster node", lastError);
    }

    private void refreshTogether() {
        CompletableFuture<Void> current;
        boolean mine;
        synchronized (refreshLock) {
            if (activeRefresh != null) {
                current = activeRefresh;
                mine = false;
            } else {
                activeRefresh = new CompletableFuture<>();
                current = activeRefresh;
                mine = true;
            }
        }
        if (!mine) {
            try {
                current.get();
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            } catch (Exception ignored) {
            }
            return;
        }
        try {
            refresh();
        } catch (RuntimeException ignored) {
            // Another attempt will follow if needed.
        } finally {
            synchronized (refreshLock) {
                activeRefresh = null;
            }
            current.complete(null);
        }
    }

    @SuppressWarnings("unchecked")
    private void applyTopology(Map<String, Object> topology) {
        Map<String, Integer> rules = new LinkedHashMap<>();
        Map<String, Object> rawRules = (Map<String, Object>) topology.get("rules");
        if (rawRules != null) {
            for (Map.Entry<String, Object> entry : rawRules.entrySet()) {
                rules.put(entry.getKey(), ((Number) entry.getValue()).intValue());
            }
        }
        int slotCount = ((Number) topology.get("slot_count")).intValue();
        int defaultDepth = ((Number) topology.get("default_depth")).intValue();
        ShardRouter router = new ShardRouter(slotCount, defaultDepth, rules);

        Map<String, NodeInfo> nodes = new LinkedHashMap<>();
        Map<String, Object> rawNodes = (Map<String, Object>) topology.get("nodes");
        if (rawNodes != null) {
            for (Map.Entry<String, Object> entry : rawNodes.entrySet()) {
                NodeInfo node = NodeInfo.fromMap(entry.getKey(), (Map<String, Object>) entry.getValue());
                if (!node.suspended()) {
                    nodes.put(node.id(), node);
                }
            }
        }

        List<Object> rawSlots = (List<Object>) topology.get("slots");
        List<Placement> slots = new ArrayList<>(rawSlots.size());
        for (Object item : rawSlots) {
            Map<String, Object> slotMap = (Map<String, Object>) item;
            String primary = (String) slotMap.get("primary");
            List<Object> inSync = (List<Object>) slotMap.get("in_sync");
            List<String> copies = new ArrayList<>();
            if (inSync != null) {
                for (Object idObj : inSync) {
                    String id = (String) idObj;
                    if (nodes.containsKey(id)) {
                        copies.add(id);
                    }
                }
            }
            if (primary != null && nodes.containsKey(primary) && !copies.contains(primary)) {
                copies.add(primary);
            }
            slots.add(new Placement(primary, List.copyOf(copies)));
        }

        long epoch = ((Number) topology.get("epoch")).longValue();
        synchronized (refreshLock) {
            TopologySnapshot cur = snapshot;
            if (epoch < cur.epoch || nodes.isEmpty()) {
                return;
            }
            failedNodes.keySet().retainAll(nodes.keySet());
            snapshot = new TopologySnapshot(epoch, router, nodes, slots, cur.written);
        }
        peers.keepOnly(nodes.keySet());
    }

    // --- Core Routing, Idempotent Writes & Multi-Slot Pipelining ---

    @Override
    public Object call(Request request) {
        Objects.requireNonNull(request, "request");
        if (isWrite(request)) {
            return executeWrite(request);
        }
        int attempts = 0;
        boolean sent = false;
        while (true) {
            attempts++;
            try {
                TopologySnapshot snap = snapshot;
                Integer slot = slotOf(request, snap.router);
                NodeInfo target = target(snap, request, slot, false);
                return sendTo(target, client -> client.call(request));
            } catch (RuntimeException ex) {
                sent |= !(ex instanceof NotSentException);
                if (!isTemporary(ex) || !canRepeat(request, ex) || attempts >= READ_ATTEMPTS || closed.get()) {
                    throw honest(ex, sent);
                }
            }
            tryElsewhere(attempts);
        }
    }

    private Object executeWrite(Request request) {
        TopologySnapshot initialSnap = snapshot;
        Integer initialSlot = slotOf(request, initialSnap.router);
        List<AssignedWriteId> taken = new ArrayList<>(1);
        Request identified = attachWriteId(request, initialSlot, taken);
        try {
            long deadline = writeTimeout != null ? monotonicMs() + writeTimeout.toMillis() : Long.MAX_VALUE;
            int attempts = 0;
            boolean sent = false;
            while (true) {
                attempts++;
                try {
                    TopologySnapshot cur = snapshot;
                    Integer curSlot = (cur.router == initialSnap.router) ? initialSlot : slotOf(request, cur.router);
                    NodeInfo target = target(cur, request, curSlot, true);
                    Object result = sendTo(target, client -> client.call(identified));
                    if (curSlot != null) {
                        cur.markWritten(curSlot, monotonicMs());
                    }
                    return result;
                } catch (RuntimeException ex) {
                    sent |= !(ex instanceof NotSentException);
                    if (!isTemporary(ex) || closed.get() || monotonicMs() > deadline) {
                        throw honest(ex, sent);
                    }
                }
                tryElsewhere(attempts);
            }
        } finally {
            releaseWriteIds(taken);
        }
    }

    @Override
    public List<Object> pipeline(List<Request> requests) {
        Objects.requireNonNull(requests, "requests");
        if (requests.isEmpty()) {
            return Collections.emptyList();
        }
        List<Object> results = new ArrayList<>(Collections.nCopies(requests.size(), null));
        TopologySnapshot initialSnap = snapshot;
        List<Integer> initialSlots = new ArrayList<>(requests.size());
        for (Request req : requests) {
            initialSlots.add(slotOf(req, initialSnap.router));
        }

        List<AssignedWriteId> taken = new ArrayList<>();
        List<Request> identified = new ArrayList<>(requests.size());
        for (int i = 0; i < requests.size(); i++) {
            identified.add(attachWriteId(requests.get(i), initialSlots.get(i), taken));
        }

        List<Integer> remaining = new ArrayList<>(requests.size());
        for (int i = 0; i < requests.size(); i++) {
            remaining.add(i);
        }

        try {
            long deadline = writeTimeout != null ? monotonicMs() + writeTimeout.toMillis() : Long.MAX_VALUE;
            int attempts = 0;
            RuntimeException refused = null;
            boolean sent = false;
            while (!remaining.isEmpty()) {
                attempts++;
                TopologySnapshot cur = snapshot;
                List<Integer> curSlots;
                if (cur.router == initialSnap.router) {
                    curSlots = initialSlots;
                } else {
                    curSlots = new ArrayList<>(requests.size());
                    for (Request req : requests) {
                        curSlots.add(slotOf(req, cur.router));
                    }
                }

                GroupOutcome outcome = runGroups(cur, identified, curSlots, remaining, results);
                remaining = outcome.failedIndices();
                refused = refused == null ? outcome.refused() : refused;
                sent |= outcome.sent();
                if (outcome.temporaryError() != null) {
                    if (closed.get() || monotonicMs() > deadline) {
                        throw honest(outcome.temporaryError(), sent);
                    }
                    tryElsewhere(attempts);
                }
            }
            if (refused != null) {
                throw refused;
            }
            return results;
        } finally {
            releaseWriteIds(taken);
        }
    }

    /**
     * @param refused what the server has answered to a request that changes plugins, and that isn't repeated
     * @param sent    whether any of the requests may have been sent
     */
    private record GroupOutcome(List<Integer> failedIndices, RuntimeException temporaryError, RuntimeException refused, boolean sent) {
    }

    private GroupOutcome runGroups(
            TopologySnapshot snap,
            List<Request> requests,
            List<Integer> slots,
            List<Integer> indices,
            List<Object> results
    ) {
        Map<NodeInfo, List<Integer>> groups = groupByTarget(snap, requests, slots, indices);
        List<Integer> failed = new ArrayList<>();
        RuntimeException temporary = null;
        RuntimeException fatal = null;
        RuntimeException refused = null;

        List<List<Integer>> members = List.copyOf(groups.values());
        List<List<TremulaClient.Outcome>> outcomes = new ArrayList<>(groups.size());
        if (groups.size() == 1) {
            outcomes.add(runGroup(groups.keySet().iterator().next(), members.get(0), requests));
        } else {
            List<CompletableFuture<List<TremulaClient.Outcome>>> futures = new ArrayList<>(groups.size());
            groups.forEach((node, group) ->
                    futures.add(startGroup(node, group, requests)));
            for (CompletableFuture<List<TremulaClient.Outcome>> future : futures) {
                outcomes.add(future.join());
            }
        }
        for (int i = 0; i < members.size(); i++) {
            List<Integer> group = members.get(i);
            RuntimeException first = firstError(outcomes.get(i));
            RuntimeException groupFatal = first != null && !isTemporary(first) ? first : null;
            RuntimeException groupTemporary = null;
            List<Integer> toRepeat = new ArrayList<>();
            for (int k = 0; k < group.size(); k++) {
                int idx = group.get(k);
                TremulaClient.Outcome outcome = outcomes.get(i).get(k);
                RuntimeException error = outcome.error();
                results.set(idx, outcome.value());
                if (changesPlugins(requests.get(idx)) && !(error instanceof NotSentException)) {
                    if (error instanceof TremulaClientException) {
                        // That is its answer, but the others can go on.
                        refused = refused == null ? error : refused;
                    } else if (error != null && groupFatal == null) {
                        groupFatal = error;
                    }
                    continue;
                }
                // What was answered is repeated, too, so that the order within a slot stays the same.
                toRepeat.add(idx);
                if (error != null && groupTemporary == null) {
                    groupTemporary = error;
                }
            }
            if (groupFatal != null) {
                fatal = fatal == null ? groupFatal : fatal;
            } else if (groupTemporary != null) {
                temporary = groupTemporary;
                failed.addAll(toRepeat);
            }
        }

        long now = monotonicMs();
        for (int idx : indices) {
            if (isWrite(requests.get(idx))) {
                Integer slot = slots.get(idx);
                if (slot != null) {
                    snap.markWritten(slot, now);
                }
            }
        }

        if (fatal != null) {
            throw fatal;
        }
        Collections.sort(failed);
        boolean sent = outcomes.stream().flatMap(List::stream).anyMatch(outcome -> !(outcome.error() instanceof NotSentException));
        return new GroupOutcome(failed, temporary, refused, sent);
    }

    private CompletableFuture<List<TremulaClient.Outcome>> startGroup(NodeInfo node, List<Integer> group, List<Request> requests) {
        try {
            return CompletableFuture.supplyAsync(() -> runGroup(node, group, requests), executor);
        } catch (RejectedExecutionException ex) {
            NotSentException error = new NotSentException("Cluster client is closed", ex);
            return CompletableFuture.completedFuture(Collections.nCopies(group.size(), new TremulaClient.Outcome(null, error)));
        }
    }

    /** A {@link NotSentException} only gets out if certainly nothing was sent, not even by another attempt or to another node. */
    private static RuntimeException honest(RuntimeException error, boolean sent) {
        return sent && error instanceof NotSentException
                ? new TremulaException("Something may have been sent before: " + error.getMessage(), error)
                : error;
    }

    private List<TremulaClient.Outcome> runGroup(NodeInfo node, List<Integer> group, List<Request> requests) {
        List<Request> batch = group.stream().map(requests::get).toList();
        try {
            List<TremulaClient.Outcome> outcomes = sendTo(node, client -> client.pipelineOutcomes(batch));
            RuntimeException error = firstError(outcomes);
            if (error != null && isTransportFailure(error)) {
                failedNodes.put(node.id(), monotonicMs());
            }
            return outcomes;
        } catch (RuntimeException ex) {
            return Collections.nCopies(batch.size(), new TremulaClient.Outcome(null, ex));
        }
    }

    private static RuntimeException firstError(List<TremulaClient.Outcome> outcomes) {
        for (TremulaClient.Outcome outcome : outcomes) {
            if (outcome.error() != null) {
                return outcome.error();
            }
        }
        return null;
    }

    private Map<NodeInfo, List<Integer>> groupByTarget(
            TopologySnapshot snap,
            List<Request> requests,
            List<Integer> slots,
            List<Integer> indices
    ) {
        Set<Integer> writtenSlots = new HashSet<>();
        boolean hasNullSlotWrite = false;
        for (int idx : indices) {
            if (isWrite(requests.get(idx))) {
                Integer slot = slots.get(idx);
                if (slot == null) {
                    hasNullSlotWrite = true;
                } else {
                    writtenSlots.add(slot);
                }
            }
        }

        Map<Integer, NodeInfo> pinnedTargets = new HashMap<>();
        NodeInfo pinnedNullTarget = null;
        NodeInfo pluginTarget = null;
        Map<NodeInfo, List<Integer>> groups = new LinkedHashMap<>();

        for (int idx : indices) {
            Integer slot = slots.get(idx);
            Request req = requests.get(idx);
            NodeInfo node;
            if (req.getOp().startsWith("plugin.")) {
                // One can depend on another, so that they have to be done in their order.
                if (pluginTarget == null) {
                    pluginTarget = target(snap, req, slot, false);
                }
                node = pluginTarget;
            } else if (slot != null && writtenSlots.contains(slot)) {
                node = pinnedTargets.computeIfAbsent(slot, s -> target(snap, req, s, true));
            } else if (slot == null && hasNullSlotWrite) {
                if (pinnedNullTarget == null) {
                    pinnedNullTarget = target(snap, req, null, true);
                }
                node = pinnedNullTarget;
            } else {
                node = target(snap, req, slot, false);
            }
            groups.computeIfAbsent(node, k -> new ArrayList<>()).add(idx);
        }
        return groups;
    }

    private <T> T sendTo(NodeInfo node, Function<TremulaClient, T> action) {
        InFlight entry = new InFlight(monotonicMs());
        inFlightCount.incrementAndGet();
        inFlightEntries.add(entry);
        ensureWatcher();
        try {
            return action.apply(peers.get(node));
        } catch (RuntimeException ex) {
            if (isTransportFailure(ex)) {
                failedNodes.put(node.id(), monotonicMs());
            }
            throw ex;
        } finally {
            inFlightEntries.remove(entry);
            inFlightCount.decrementAndGet();
        }
    }

    private void ensureWatcher() {
        if (!closed.get() && watching.compareAndSet(false, true)) {
            executor.execute(this::watchOutstanding);
        }
    }

    private void watchOutstanding() {
        int idle = 0;
        long backoff = WATCH_MS;
        long lastRefresh = 0L;
        while (true) {
            try {
                Thread.sleep(WATCH_MS);
            } catch (InterruptedException ex) {
                watching.set(false);
                Thread.currentThread().interrupt();
                return;
            }
            if (closed.get()) {
                watching.set(false);
                return;
            }
            if (inFlightCount.get() == 0) {
                idle++;
                if (idle > 50) {
                    watching.set(false);
                    if (inFlightCount.get() > 0 && watching.compareAndSet(false, true)) {
                        idle = 0;
                        continue;
                    }
                    return;
                }
                backoff = WATCH_MS;
                continue;
            }
            idle = 0;
            long now = monotonicMs();
            boolean late = false;
            for (InFlight entry : inFlightEntries) {
                if (now - entry.since > PATIENCE_MS) {
                    late = true;
                    break;
                }
            }
            if (late) {
                if (now - lastRefresh >= backoff) {
                    lastRefresh = now;
                    refreshTogether();
                    backoff = Math.min(backoff * 2L, MAX_REFRESH_BACKOFF_MS);
                }
            } else {
                backoff = WATCH_MS;
            }
        }
    }

    private NodeInfo target(TopologySnapshot snap, Request request, Integer slot, boolean writes) {
        Map<String, Object> opts = request.getOpts();
        boolean primaryOnly = writes || (opts != null && "primary".equals(opts.get("consistency")));
        long now = monotonicMs();

        if (slot != null && slot >= 0 && slot < snap.slots.size()) {
            Placement placement = snap.slots.get(slot);
            if (!primaryOnly && (now - snap.lastWritten(slot) < READ_YOUR_WRITES_MS)) {
                primaryOnly = true;
            }
            String chosenId = null;
            if (primaryOnly) {
                chosenId = placement.primary();
            } else if (!placement.copies().isEmpty()) {
                List<String> copies = placement.copies();
                chosenId = copies.get(ThreadLocalRandom.current().nextInt(copies.size()));
            }
            if (chosenId != null) {
                NodeInfo node = snap.nodes.get(chosenId);
                if (node != null && !avoid(node.id(), now)) {
                    return node;
                }
            }
        }

        List<NodeInfo> all = snap.nodeList;
        if (all.isEmpty()) {
            throw new TremulaException("No active cluster nodes available");
        }
        if (failedNodes.isEmpty()) {
            return all.get(ThreadLocalRandom.current().nextInt(all.size()));
        }
        List<NodeInfo> good = new ArrayList<>(all.size());
        for (NodeInfo n : all) {
            if (!avoid(n.id(), now)) {
                good.add(n);
            }
        }
        List<NodeInfo> pool = good.isEmpty() ? all : good;
        return pool.get(ThreadLocalRandom.current().nextInt(pool.size()));
    }

    private boolean avoid(String nodeId, long nowMs) {
        Long failedAt = failedNodes.get(nodeId);
        return failedAt != null && (nowMs - failedAt) < AVOID_MS;
    }

    private void tryElsewhere(int attempts) {
        if (attempts > 1) {
            int maxMs = Math.min(250, 5 << Math.min(attempts, 6));
            long sleepMs = ThreadLocalRandom.current().nextInt(1, maxMs + 1);
            try {
                Thread.sleep(sleepMs);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new TremulaException("Interrupted during cluster retry backoff", ex);
            }
        }
        refreshTogether();
    }

    private record AssignedWriteId(WriteIds tracker, WriteIds.WriteId id) {
    }

    private Request attachWriteId(Request request, Integer slot, List<AssignedWriteId> taken) {
        if (!isWrite(request)) {
            return request;
        }
        if (request.getOpts() != null && request.getOpts().containsKey("write_id")) {
            return request;
        }
        WriteIds tracker = writeIdsFor(slot);
        WriteIds.WriteId id = tracker.take();
        taken.add(new AssignedWriteId(tracker, id));
        return id.attach(request);
    }

    private void releaseWriteIds(List<AssignedWriteId> taken) {
        for (AssignedWriteId entry : taken) {
            entry.tracker().answered(entry.id());
        }
    }

    private WriteIds writeIdsFor(Integer slot) {
        if (slot == null) {
            return nilWriteIds;
        }
        return slotWriteIds.computeIfAbsent(slot, s -> new WriteIds(sessionPrefix + "." + s));
    }

    static boolean isWrite(Request request) {
        return WRITE_OPS.contains(request.getOp());
    }

    @SuppressWarnings("unchecked")
    private static Integer slotOf(Request request, ShardRouter router) {
        String path = request.getPath();
        if (path != null && !"batch".equals(request.getOp())) {
            return router.routeSlot(path);
        }
        if (path != null) {
            return router.routeSlot(path);
        }
        Map<String, Object> opts = request.getOpts();
        if (opts != null && opts.get("sources") instanceof List<?> sources) {
            for (Object src : sources) {
                if (src instanceof String s) {
                    return router.routeSlot(s);
                }
            }
        }
        if ("batch".equals(request.getOp())) {
            if (opts != null && opts.get("guards") instanceof List<?> guards) {
                for (Object g : guards) {
                    if (g instanceof Map<?, ?> gm && gm.get("path") instanceof String gp) {
                        return router.routeSlot(gp);
                    }
                }
            }
            if (request.getValue() instanceof List<?> ops) {
                for (Object opObj : ops) {
                    if (opObj instanceof List<?> parts && parts.size() >= 2) {
                        if (parts.get(1) instanceof String p) {
                            return router.routeSlot(p);
                        }
                        if (parts.size() >= 4 && parts.get(3) instanceof Map<?, ?> nestedOpts
                                && nestedOpts.get("sources") instanceof List<?> sources) {
                            for (Object src : sources) {
                                if (src instanceof String s) {
                                    return router.routeSlot(s);
                                }
                            }
                        }
                    }
                }
            }
        }
        return null;
    }

    /**
     * Rolling back a plugin twice leads back to where it was, so it must not be sent again if it may have been sent. After
     * {@code TRYAGAIN}, it isn't known either whether it has happened.
     */
    private static boolean canRepeat(Request request, RuntimeException error) {
        return !rollsBack(request) || error instanceof NotSentException;
    }

    /**
     * In a pipeline, these are never repeated if they may have been sent: another change of the same plugin can follow, which
     * an earlier one must not undo.
     */
    private static boolean changesPlugins(Request request) {
        return switch (request.getOp()) {
            case "plugin.attach", "plugin.detach", "plugin.prune" -> true;
            default -> false;
        };
    }

    private static boolean rollsBack(Request request) {
        return "plugin.attach".equals(request.getOp())
                && request.getOpts() != null && Boolean.TRUE.equals(request.getOpts().get("former"));
    }

    private static boolean isTemporary(Throwable ex) {
        if (ex instanceof TremulaClientException ce) {
            return "TRYAGAIN".equals(ce.getCode());
        }
        return isTransportFailure(ex);
    }

    private static boolean isTransportFailure(Throwable ex) {
        if (ex instanceof NotSentException || ex instanceof IOException || ex instanceof UncheckedIOException) {
            return true;
        }
        if (ex instanceof TremulaException && !(ex instanceof TremulaClientException) && !(ex instanceof ProtocolException)) {
            Throwable cause = ex.getCause();
            return cause instanceof IOException || cause instanceof UncheckedIOException;
        }
        return false;
    }

    private static long monotonicMs() {
        return System.nanoTime() / 1_000_000L;
    }

    // --- Peer Connection Pool ---

    private static final class PeerPool {
        private final String token;
        private final boolean tls;
        private final SSLContext sslContext;
        private final Duration connectTimeout;
        private final ConcurrentHashMap<String, TremulaClient> pool = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, Object> nodeLocks = new ConcurrentHashMap<>();
        private volatile boolean closed = false;

        PeerPool(String token, boolean tls, SSLContext sslContext, Duration connectTimeout) {
            this.token = token;
            this.tls = tls;
            this.sslContext = sslContext;
            this.connectTimeout = connectTimeout != null ? connectTimeout : Duration.ofSeconds(5);
        }

        TremulaClient get(NodeInfo node) {
            if (closed) {
                throw new NotSentException("Cluster client is closed");
            }
            TremulaClient existing = pool.get(node.id());
            if (existing != null && !existing.isClosed()) {
                return existing;
            }
            Object lock = nodeLocks.computeIfAbsent(node.id(), k -> new Object());
            synchronized (lock) {
                if (closed) {
                    throw new NotSentException("Cluster client is closed");
                }
                existing = pool.get(node.id());
                if (existing != null && !existing.isClosed()) {
                    return existing;
                }
                TremulaClient created = TremulaClient.builder()
                        .host(node.host())
                        .port(node.port())
                        .token(token)
                        .tls(tls)
                        .sslContext(sslContext)
                        .tlsName(node.tlsName())
                        .connectTimeout(connectTimeout)
                        .build();
                pool.put(node.id(), created);
                // Afterwards, because closeAll could have missed it otherwise.
                if (closed) {
                    created.close();
                    throw new NotSentException("Cluster client is closed");
                }
                return created;
            }
        }

        void keepOnly(Set<String> activeIds) {
            List<TremulaClient> removed = new ArrayList<>();
            for (String key : List.copyOf(pool.keySet())) {
                if (!activeIds.contains(key)) {
                    TremulaClient client = pool.remove(key);
                    nodeLocks.remove(key);
                    if (client != null) {
                        removed.add(client);
                    }
                }
            }
            for (TremulaClient client : removed) {
                client.close();
            }
        }

        void closeAll() {
            closed = true;
            List<TremulaClient> all = new ArrayList<>(pool.values());
            pool.clear();
            nodeLocks.clear();
            for (TremulaClient client : all) {
                client.close();
            }
        }
    }

    // --- Builder ---

    public static final class Builder {
        private final List<HostPort> seeds = new ArrayList<>();
        private String token;
        private boolean tls = false;
        private SSLContext sslContext;
        private Duration connectTimeout;
        private Duration writeTimeout;

        private Builder() {
        }

        public Builder addSeed(String host, int port) {
            this.seeds.add(new HostPort(host, port));
            return this;
        }

        public Builder seeds(List<HostPort> seeds) {
            this.seeds.addAll(Objects.requireNonNull(seeds, "seeds"));
            return this;
        }

        public Builder token(String token) {
            this.token = token;
            return this;
        }

        public Builder tls(boolean tls) {
            this.tls = tls;
            return this;
        }

        public Builder sslContext(SSLContext sslContext) {
            this.sslContext = sslContext;
            if (sslContext != null) {
                this.tls = true;
            }
            return this;
        }

        public Builder connectTimeout(Duration connectTimeout) {
            this.connectTimeout = connectTimeout;
            return this;
        }

        public Builder writeTimeout(Duration writeTimeout) {
            this.writeTimeout = writeTimeout;
            return this;
        }

        public TremulaClusterClient build() {
            return new TremulaClusterClient(this);
        }
    }
}
