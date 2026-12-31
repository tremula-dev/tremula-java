package dev.tremula;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class TremulaClientIntegrationTest {
    private static final String DEFAULT_BIN = "/Users/stephenbelanger/Code/crystal/tremula/tremula/bin/tremula";
    private static Path serverBin;
    private static Process serverProcess;
    private static int serverPort;
    private static TremulaClient client;

    static Path resolveBinary() {
        String env = System.getenv("TREMULA_BIN");
        return Path.of(env != null && !env.isBlank() ? env : DEFAULT_BIN);
    }

    static int findFreePort() throws IOException {
        try (ServerSocket ss = new ServerSocket(0)) {
            ss.setReuseAddress(true);
            return ss.getLocalPort();
        }
    }

    static Process startServer(List<String> args) throws IOException {
        ProcessBuilder pb = new ProcessBuilder(args);
        pb.redirectErrorStream(true);
        pb.redirectOutput(ProcessBuilder.Redirect.DISCARD);
        return pb.start();
    }

    static void waitUntilReady(int port, String token) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000L;
        Throwable last = null;
        while (System.currentTimeMillis() < deadline) {
            try (TremulaClient c = TremulaClient.builder()
                    .host("127.0.0.1")
                    .port(port)
                    .token(token)
                    .connectTimeout(Duration.ofSeconds(1))
                    .build()) {
                if ("pong".equals(c.ping())) {
                    return;
                }
            } catch (Throwable t) {
                last = t;
                Thread.sleep(50);
            }
        }
        throw new AssertionError("Tremula server on port " + port + " did not become ready", last);
    }

    static void stopProcess(Process process) {
        if (process != null) {
            process.destroy();
            try {
                if (!process.waitFor(2, java.util.concurrent.TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                    process.waitFor(2, java.util.concurrent.TimeUnit.SECONDS);
                }
            } catch (InterruptedException e) {
                process.destroyForcibly();
                Thread.currentThread().interrupt();
            }
        }
    }

    @BeforeAll
    static void setUpServer() throws Exception {
        serverBin = resolveBinary();
        Assumptions.assumeTrue(Files.isExecutable(serverBin),
                "Skipping integration tests: tremula binary not found at " + serverBin);

        serverPort = findFreePort();
        serverProcess = startServer(List.of(
                serverBin.toString(),
                "--port=" + serverPort,
                "--allow-unauthenticated"
        ));
        waitUntilReady(serverPort, null);
        client = TremulaClient.connect("127.0.0.1", serverPort);
    }

    @AfterAll
    static void tearDownServer() {
        if (client != null) {
            client.close();
        }
        stopProcess(serverProcess);
    }

    @BeforeEach
    void resetStore() {
        client.flush();
    }

    @Test
    void connectionAndAdminCommands() {
        assertEquals("pong", client.ping());
        assertEquals("hello-world", client.ping("hello-world"));

        Map<String, Object> hello = client.hello();
        assertEquals("tremula", hello.get("server"));
        assertEquals(1L, hello.get("wire_version"));
        assertEquals("cbor", hello.get("encoding"));

        assertNotNull(client.info().get("version"));
        assertNotNull(client.metrics());
        assertEquals(0L, client.dbsize());

        client.set("admin_k", "v");
        assertEquals(1L, client.dbsize());
        assertNotNull(client.memoryUsage("admin_k"));
        assertNotNull(client.memoryStats().get("used_bytes"));
        assertNotNull(client.memoryTop(5));

        assertTrue(client.shardSetDepth("custom_ns", 2));
        assertEquals(2L, client.shardRules().get("custom_ns"));
        Map<String, Object> route = client.shardRoute("custom_ns.a.b");
        assertEquals(Boolean.TRUE, route.get("single_shard"));
        assertEquals("custom_ns.a", route.get("owner_key"));
        assertFalse(client.shardStats().isEmpty());
        assertTrue(client.shardDelDepth("custom_ns"));
    }

    @Test
    void treeOperationsFilterQueriesAndExpiry() {
        Map<String, Object> user = new LinkedHashMap<>();
        user.put("name", "Ada");
        user.put("age", 36L);
        assertTrue(client.set("users.ada", user));
        assertEquals("Ada", client.get("users.ada.name"));
        assertEquals("map", client.type("users.ada"));
        assertTrue(client.exists("users.ada"));
        assertTrue(client.children("users").contains("ada"));

        // getMeta + optimistic locking via if_version
        Map<String, Object> meta = client.getMeta("users.ada.name");
        assertNotNull(meta);
        assertEquals("Ada", meta.get("value"));
        long version = ((Number) meta.get("version")).longValue();
        assertFalse(client.set("users.ada.name", "Wrong", SetOptions.builder().ifVersion(version + 99).build()));
        assertTrue(client.set("users.ada.name", "Grace", SetOptions.builder().ifVersion(version).build()));
        assertEquals("Grace", client.get("users.ada.name"));

        // nx / xx
        assertFalse(client.set("users.ada.name", "No", SetOptions.builder().nx(true).build()));
        assertTrue(client.set("users.ada.name", "Ada", SetOptions.builder().xx(true).build()));

        // merge
        assertTrue(client.merge("users.ada", Map.of("role", "engineer")));
        assertEquals("engineer", client.get("users.ada.role"));
        assertEquals("Ada", client.get("users.ada.name"));

        // Filter query: cart[?(@.qty > 1)].sku
        List<Map<String, Object>> cart = List.of(
                Map.of("sku", "A1", "qty", 1L),
                Map.of("sku", "B2", "qty", 3L),
                Map.of("sku", "C3", "qty", 5L)
        );
        assertTrue(client.set("cart", cart));
        assertEquals(List.of("B2", "C3"), client.get("cart[?(@.qty > 1)].sku"));

        // Numeric & boolean ops
        assertEquals(1L, client.incr("counters.hits"));
        assertEquals(6L, client.incr("counters.hits", 5L));
        assertEquals(4L, client.decr("counters.hits", 2L));
        assertEquals(2.5d, client.incrFloat("counters.score", 2.5d), 1e-9);
        assertTrue(client.toggle("flags.beta"));
        assertFalse(client.toggle("flags.beta"));

        // Instant (Tag 0) and binary bytes round-trip
        Instant now = Instant.parse("2026-01-02T03:04:05Z");
        client.set("ts.created", now);
        assertEquals(now, client.get("ts.created"));
        byte[] bin = new byte[]{1, 2, 3, (byte) 0xff};
        client.set("blob.data", bin);
        assertArrayEquals(bin, (byte[]) client.get("blob.data"));

        // Expiry: expire, pttl, ttl, touch, persist
        assertTrue(client.set("ephemeral", "v", SetOptions.builder().idleTtlMs(10_000L).build()));
        assertTrue(client.touch("ephemeral"));
        assertTrue(client.expire("ephemeral", 30_000L));
        assertTrue(client.pttl("ephemeral") > 0L);
        assertTrue(client.ttl("ephemeral") > 0L);
        assertTrue(client.persist("ephemeral"));
        assertEquals(-1L, client.pttl("ephemeral"));

        // Delete
        assertEquals(1L, client.del("ephemeral"));
        assertFalse(client.exists("ephemeral"));
    }

    @Test
    void batchWithPassingAndFailingGuards() {
        client.set("acct.balance", 100L);

        // Passing guard
        Map<String, Object> ok = client.batch(
                List.of(
                        Request.of("decr", "acct.balance", 25L),
                        Request.of("set", "acct.status", "updated")
                ),
                List.of(Map.of("path", "acct.balance", "op", ">=", "value", 50L)),
                null,
                null
        );
        assertEquals(Boolean.TRUE, ok.get("committed"));
        assertEquals(75L, client.get("acct.balance"));
        assertEquals("updated", client.get("acct.status"));

        // Failing guard
        Map<String, Object> fail = client.batch(
                List.of(Request.of("decr", "acct.balance", 100L)),
                List.of(Map.of("path", "acct.balance", "op", ">=", "value", 100L)),
                null,
                null
        );
        assertEquals(Boolean.FALSE, fail.get("committed"));
        assertEquals(0L, fail.get("failed_guard"));
        assertEquals(75L, client.get("acct.balance"));
    }

    @Test
    void leases() {
        Map<String, Object> acq = client.leaseAcquire("locks.job1", 10_000L, "worker-1");
        assertEquals(Boolean.TRUE, acq.get("acquired"));
        long fence = ((Number) acq.get("fence")).longValue();

        // Contending owner cannot acquire
        Map<String, Object> contended = client.leaseAcquire("locks.job1", 10_000L, "worker-2");
        assertEquals(Boolean.FALSE, contended.get("acquired"));

        // Renew
        Map<String, Object> renewed = client.leaseRenew("locks.job1", fence, 15_000L);
        assertEquals(Boolean.TRUE, renewed.get("renewed"));
        long newFence = ((Number) renewed.get("fence")).longValue();
        assertTrue(newFence >= fence);

        // Release
        assertTrue(client.leaseRelease("locks.job1", newFence));
        Map<String, Object> acq2 = client.leaseAcquire("locks.job1", 10_000L, "worker-2");
        assertEquals(Boolean.TRUE, acq2.get("acquired"));
    }

    @Test
    void listsSetsAndSortedSets() {
        // Lists
        assertEquals(2L, client.listPush("q.items", List.of("a", "b")));
        assertEquals(3L, client.listPush("q.items", List.of("z"), true));
        assertEquals(3L, client.listLen("q.items"));
        assertEquals(List.of("z", "a", "b"), client.listRange("q.items", 0, -1));
        assertEquals("z", client.listPop("q.items", true));
        assertEquals("b", client.listPop("q.items", false));

        // Sets (Tag 258)
        assertEquals(3L, client.setAdd("tags.java", List.of("fast", "typed", "cbor")));
        assertEquals(3L, client.setCard("tags.java"));
        assertTrue(client.setIsMember("tags.java", "cbor"));
        assertEquals(Set.of("fast", "typed", "cbor"), client.setMembers("tags.java"));
        assertEquals(1L, client.setRem("tags.java", List.of("typed")));
        assertFalse(client.setIsMember("tags.java", "typed"));

        // Sorted sets
        assertEquals(1L, client.zsetAdd("lb.scores", "alice", 100.0));
        assertEquals(2L, client.zsetAdd("lb.scores", List.of(
                List.of("bob", 250.0),
                List.of("carol", 175.0)
        )));
        assertEquals(3L, client.zsetCard("lb.scores"));
        assertEquals(250.0, client.zsetScore("lb.scores", "bob"), 1e-9);
        assertEquals(0L, client.zsetRank("lb.scores", "bob", true));
        assertEquals(200.0, client.zsetIncr("lb.scores", "carol", 25.0), 1e-9);
        assertEquals(3, client.zsetRange("lb.scores", 0, -1, true).size());
        assertEquals(2, client.zsetRangeByScore("lb.scores", 150.0, 300.0, 10L, false).size());
        assertEquals(1, client.zsetPopMin("lb.scores", 1).size());
        assertEquals(1, client.zsetPopMax("lb.scores", 1).size());
        assertEquals(1L, client.zsetRem("lb.scores", List.of("carol")));
        assertEquals(0L, client.zsetCard("lb.scores"));
    }

    @Test
    void streamsAndConsumerGroups() {
        String id1 = client.streamAdd("events.orders", Map.of("order", 1L));
        String id2 = client.streamAdd("events.orders", Map.of("order", 2L));
        String id3 = client.streamAdd("events.orders", Map.of("order", 3L));
        assertNotNull(id1);
        assertEquals(3L, client.streamLen("events.orders"));
        assertEquals(3, client.streamRange("events.orders").size());

        assertTrue(client.streamGroupCreate("events.orders", "workers", "0-0", true));
        List<Object> read = client.streamGroupRead("events.orders", "workers", "c1", 2);
        assertEquals(2, read.size());

        List<Object> pending = client.streamGroupPending("events.orders", "workers", "c1");
        assertEquals(2, pending.size());

        assertEquals(2L, client.streamGroupAck("events.orders", "workers", List.of(id1, id2)));
        assertEquals(0, client.streamGroupPending("events.orders", "workers", "c1").size());

        assertTrue(client.streamTrim("events.orders", 1L, null) >= 1L);
        assertEquals(1L, client.streamLen("events.orders"));
        assertNotNull(id3);
    }

    @Test
    void bloomHllTimeSeriesBitmapsAndIndexes() {
        // Bloom
        assertEquals(2L, client.bloomAdd("bf.seen", List.of("a", "b"), 1000L, 0.01));
        assertEquals(0L, client.bloomAdd("bf.seen", "a"));
        assertTrue(client.bloomExists("bf.seen", "a"));
        assertFalse(client.bloomExists("bf.seen", "never-added"));
        Map<String, Object> bfInfo = client.bloomInfo("bf.seen");
        assertNotNull(bfInfo);
        assertEquals(2L, bfInfo.get("count"));

        // HyperLogLog
        assertTrue(client.hllAdd("hll.a", List.of("u1", "u2", "u3")));
        assertTrue(client.hllAdd("hll.b", List.of("u3", "u4", "u5")));
        assertTrue(client.hllCount("hll.a") >= 2L);
        long merged = client.hllMerge("hll.merged", List.of("hll.a", "hll.b"));
        assertTrue(merged >= 4L);

        // Time series
        client.tsAdd("metrics.cpu", 10.0, 1_000L, null, null);
        client.tsAdd("metrics.cpu", 20.0, 1_500L, null, null);
        client.tsAdd("metrics.cpu", 40.0, 2_000L, null, null);
        assertEquals(3L, client.tsLen("metrics.cpu"));
        assertEquals(3, client.tsRange("metrics.cpu", 0L, 5_000L).size());
        List<Object> latest = client.tsLatest("metrics.cpu");
        assertEquals(2_000L, latest.get(0));
        assertEquals(40.0, ((Number) latest.get(1)).doubleValue(), 1e-9);
        List<Object> agg = client.tsAggregate("metrics.cpu", "avg", 1_000L);
        assertEquals(2, agg.size());

        // Bitmaps
        assertEquals(0L, client.bitSet("bits.a", 1L, 1L));
        assertEquals(0L, client.bitSet("bits.a", 3L, 1L));
        assertEquals(1L, client.bitGet("bits.a", 1L));
        assertEquals(2L, client.bitCount("bits.a"));
        assertEquals(0L, client.bitSet("bits.b", 3L, 1L));
        assertEquals(0L, client.bitSet("bits.b", 5L, 1L));
        assertTrue(client.bitOp("bits.and", "and", List.of("bits.a", "bits.b")) >= 1L);
        assertEquals(1L, client.bitCount("bits.and"));

        // Secondary indexes
        client.set("profiles.p1", Map.of("email", "ada@example.com", "role", "admin"));
        client.set("profiles.p2", Map.of("email", "grace@example.com", "role", "admin"));
        client.set("profiles.p3", Map.of("email", "linus@example.com", "role", "user"));

        Map<String, Object> idx = client.indexCreate("by_role", "profiles", "role");
        assertNotNull(idx);
        assertFalse(client.indexList().isEmpty());

        @SuppressWarnings("unchecked")
        List<Object> matches = (List<Object>) client.indexQuery("by_role", "admin", false);
        assertEquals(2, matches.size());
        @SuppressWarnings("unchecked")
        Map<String, Object> withValues = (Map<String, Object>) client.indexQuery("by_role", "admin", true);
        assertEquals(2, withValues.size());
        assertTrue(client.indexDrop("by_role"));
    }

    @Test
    void preparedPathsPipelineNoReplyAndErrors() {
        // preparePath ("PH" 6-byte handle)
        byte[] handle = client.preparePath("prep.key");
        assertEquals(6, handle.length);
        assertEquals((byte) 'P', handle[0]);
        assertEquals((byte) 'H', handle[1]);

        assertTrue(client.set(handle, "prepared-val", null, null));
        assertEquals("prepared-val", client.get(handle, null));
        assertTrue(client.exists(handle, null));
        assertEquals(1L, client.del(handle, null, null));

        // pipeline
        List<Object> pipeRes = client.pipeline(List.of(
                Request.of("set", "p.a", 10L),
                Request.of("incr", "p.a", 5L),
                Request.of("get", "p.a")
        ));
        assertEquals(List.of(Boolean.TRUE, 15L, 15L), pipeRes);

        // sendNoReply
        client.sendNoReply("incr", "noreply.counter", null, null);
        client.sendNoReply("incr", "noreply.counter", null, null);
        assertEquals(2L, client.get("noreply.counter"));

        // Error handling
        client.set("err.str", "not-a-list");
        WrongTypeException wte = assertThrows(WrongTypeException.class, () -> client.listPush("err.str", List.of("x")));
        assertEquals("WRONGTYPE", wte.getCode());

        InvalidPathException ipe = assertThrows(InvalidPathException.class, () -> client.set("bad[path", "x"));
        assertEquals("INVALIDPATH", ipe.getCode());
    }

    @Test
    void liveSubscriptionsWatchStreamFollowAndLiveQuery() {
        // watch
        try (TremulaSubscription sub = client.watch("sub.watch")) {
            assertNotNull(sub.getAck());
            client.set("sub.watch.x", 42L);
            @SuppressWarnings("unchecked")
            Map<String, Object> ev = (Map<String, Object>) sub.receive(Duration.ofSeconds(3));
            assertNotNull(ev);
            assertEquals("watch", ev.get("kind"));
            assertEquals("change", ev.get("event"));
            assertEquals("sub.watch.x", ev.get("path"));
            assertTrue(client.unsubscribe(sub));
            assertTrue(sub.isClosed());
            assertFalse(client.unsubscribe(sub));
        }

        // streamFollow
        client.streamAdd("sub.stream", Map.of("n", 1L));
        try (TremulaSubscription sub = client.streamFollow("sub.stream", "0-0")) {
            @SuppressWarnings("unchecked")
            Map<String, Object> first = (Map<String, Object>) sub.receive(Duration.ofSeconds(3));
            assertNotNull(first);
            assertEquals("stream", first.get("kind"));
            assertEquals("entry", first.get("event"));

            client.streamAdd("sub.stream", Map.of("n", 2L));
            @SuppressWarnings("unchecked")
            Map<String, Object> second = (Map<String, Object>) sub.receive(Duration.ofSeconds(3));
            assertNotNull(second);
            assertEquals("entry", second.get("event"));
        }

        // liveQuery
        client.set("lq.items", List.of(Map.of("sku", "A", "qty", 1L)));
        try (TremulaSubscription sub = client.liveQuery("lq.items[?(@.qty > 1)].sku")) {
            @SuppressWarnings("unchecked")
            Map<String, Object> initial = (Map<String, Object>) sub.receive(Duration.ofSeconds(3));
            assertNotNull(initial);
            assertEquals("live_query", initial.get("kind"));
            assertEquals("initial", initial.get("event"));

            client.set("lq.items", List.of(
                    Map.of("sku", "A", "qty", 1L),
                    Map.of("sku", "B", "qty", 5L)
            ));
            @SuppressWarnings("unchecked")
            Map<String, Object> update = (Map<String, Object>) sub.receive(Duration.ofSeconds(3));
            assertNotNull(update);
            assertEquals("update", update.get("event"));
            assertEquals(List.of("B"), update.get("value"));
        }
    }

    enum SessionRole {
        ADMIN,
        USER
    }

    record CartItem(String sku, int qty, double price) {
    }

    record Session(
            @TremulaField("user_id") String userId,
            int views,
            SessionRole role,
            List<CartItem> items,
            Set<String> tags,
            Optional<String> coupon,
            Instant createdAt,
            byte[] token,
            @TremulaField(ignore = true) String localOnly
    ) {
    }

    record SessionPatch(@TremulaField("user_id") String userId, Optional<String> coupon) {
    }

    @Test
    void objectMappingSetMergeSurgicalIncrAndTypedGet() {
        Instant created = Instant.parse("2026-06-15T08:00:00Z");
        byte[] token = new byte[]{0x0a, 0x0b, 0x0c};
        Session initial = new Session(
                "ada",
                0,
                SessionRole.ADMIN,
                List.of(new CartItem("KB-1", 1, 149.99), new CartItem("MS-2", 2, 49.50)),
                new LinkedHashSet<>(List.of("pro", "early-access")),
                Optional.empty(),
                created,
                token,
                "transient-secret"
        );

        assertTrue(client.setObject("sessions.s1", initial, SetOptions.builder().ttlMs(60_000L).build()));
        assertEquals(1L, client.incr("sessions.s1.views"));

        Session hydrated = client.get("sessions.s1", Session.class);
        assertNotNull(hydrated);
        assertEquals("ada", hydrated.userId());
        assertEquals(1, hydrated.views());
        assertEquals(SessionRole.ADMIN, hydrated.role());
        assertEquals(List.of(new CartItem("KB-1", 1, 149.99), new CartItem("MS-2", 2, 49.50)), hydrated.items());
        assertEquals(Set.of("pro", "early-access"), hydrated.tags());
        assertEquals(Optional.empty(), hydrated.coupon());
        assertEquals(created, hydrated.createdAt());
        assertArrayEquals(token, hydrated.token());
        assertNull(hydrated.localOnly());

        // mergeObject updates fields without clobbering views or nested items
        assertTrue(client.mergeObject("sessions.s1", new SessionPatch("ada", Optional.of("WELCOME10"))));
        Session afterMerge = client.get("sessions.s1", Session.class);
        assertNotNull(afterMerge);
        assertEquals(1, afterMerge.views());
        assertEquals(Optional.of("WELCOME10"), afterMerge.coupon());
        assertEquals(2, afterMerge.items().size());

        // Missing path returns null
        assertNull(client.get("sessions.does_not_exist", Session.class));
    }

    @Test
    void aclAuthentication() throws Exception {
        int authPort = findFreePort();
        Process authServer = startServer(List.of(
                serverBin.toString(),
                "--port=" + authPort,
                "--acl=secret:admin:*=rwsa"
        ));
        try {
            waitUntilReady(authPort, "secret");

            // Unauthenticated client fails with NOAUTH
            try (TremulaClient unauth = TremulaClient.connect("127.0.0.1", authPort)) {
                TremulaClientException ex = assertThrows(TremulaClientException.class, () -> unauth.get("k"));
                assertEquals("NOAUTH", ex.getCode());

                // Explicit auth succeeds
                Map<String, Object> authRes = unauth.auth("secret");
                assertEquals(Boolean.TRUE, authRes.get("authenticated"));
                assertTrue(unauth.set("auth.ok", true));
                assertEquals(Boolean.TRUE, unauth.get("auth.ok"));
            }

            // Auto-auth with valid token succeeds
            try (TremulaClient authed = TremulaClient.connect("127.0.0.1", authPort, "secret")) {
                assertEquals(Boolean.TRUE, authed.get("auth.ok"));
            }

            // Bad token fails with NOAUTH
            TremulaClientException bad = assertThrows(TremulaClientException.class,
                    () -> TremulaClient.connect("127.0.0.1", authPort, "wrong-secret"));
            assertEquals("NOAUTH", bad.getCode());
        } finally {
            stopProcess(authServer);
        }
    }
}
