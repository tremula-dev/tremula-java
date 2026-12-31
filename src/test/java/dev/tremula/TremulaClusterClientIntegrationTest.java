package dev.tremula;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class TremulaClusterClientIntegrationTest {
    private static Path serverBin;
    private static Path storeDir;
    private static final List<Process> nodes = new ArrayList<>();
    private static final List<Integer> ports = new ArrayList<>();
    private static TremulaClusterClient cluster;

    @BeforeAll
    static void setUpCluster() throws Exception {
        serverBin = TremulaClientIntegrationTest.resolveBinary();
        Assumptions.assumeTrue(Files.isExecutable(serverBin),
                "Skipping cluster integration tests: tremula binary not found at " + serverBin);

        storeDir = Files.createTempDirectory("tremula-java-cluster-");
        String storeUri = "file://" + storeDir.toAbsolutePath();

        for (int i = 0; i < 3; i++) {
            int port = TremulaClientIntegrationTest.findFreePort();
            ports.add(port);
            Process p = TremulaClientIntegrationTest.startServer(List.of(
                    serverBin.toString(),
                    "--port=" + port,
                    "--node-name=node" + (i + 1),
                    "--store=" + storeUri,
                    "--no-journal",
                    "--shard-depth=sessions=2",
                    "--allow-unauthenticated"
            ));
            nodes.add(p);
        }

        for (int port : ports) {
            TremulaClientIntegrationTest.waitUntilReady(port, null);
        }

        List<TremulaClusterClient.HostPort> seeds = ports.stream()
                .map(p -> new TremulaClusterClient.HostPort("127.0.0.1", p))
                .toList();

        // Wait until all 3 nodes have joined the cluster topology
        long deadline = System.currentTimeMillis() + 15_000L;
        while (true) {
            TremulaClusterClient c = TremulaClusterClient.builder()
                    .seeds(seeds)
                    .writeTimeout(Duration.ofSeconds(15))
                    .build();
            if (c.getNodes().size() == 3) {
                cluster = c;
                break;
            }
            c.close();
            if (System.currentTimeMillis() > deadline) {
                fail("Cluster did not converge to 3 nodes in time");
            }
            Thread.sleep(100);
        }
    }

    @AfterAll
    static void tearDownCluster() throws IOException {
        if (cluster != null) {
            cluster.close();
        }
        for (Process p : nodes) {
            TremulaClientIntegrationTest.stopProcess(p);
        }
        if (storeDir != null && Files.exists(storeDir)) {
            try (Stream<Path> walk = Files.walk(storeDir)) {
                walk.sorted(Comparator.reverseOrder()).forEach(path -> {
                    try {
                        Files.deleteIfExists(path);
                    } catch (IOException ignored) {
                    }
                });
            }
        }
    }

    @Test
    void topologyRoutingConsistencyPipelineAndFailover() {
        // 1. Topology discovery & shard-depth rules
        assertTrue(cluster.getEpoch() > 0L);
        assertEquals(3, cluster.getNodes().size());
        assertEquals(256, cluster.getRouter().getSlotCount());
        assertEquals(2, cluster.getRouter().getRules().get("sessions"));
        assertEquals(140, cluster.getRouter().routeSlot("sessions.s1.user"));
        assertEquals(165, cluster.getRouter().routeSlot("sessions.s2"));

        // 2. Durable & replicated writes + read-your-writes
        assertTrue(cluster.set("sessions.s1.user", "alice", SetOptions.builder().consistency("durable").build()));
        assertEquals("alice", cluster.get("sessions.s1.user", "eventual"));
        assertEquals("alice", cluster.get("sessions.s1.user", "primary"));

        assertTrue(cluster.set("sessions.s2.user", "bob", SetOptions.builder().consistency("replicated").build()));
        assertEquals("bob", cluster.get("sessions.s2.user", "eventual"));

        // 3. Multi-slot pipeline spanning different ownership roots & slots
        List<Object> pipeRes = cluster.pipeline(List.of(
                Request.of("set", "sessions.s1.count", 1L),
                Request.of("incr", "sessions.s1.count", 4L),
                Request.of("set", "sessions.s2.count", 10L),
                Request.of("set", "users.42.name", "ada"),
                Request.of("get", "sessions.s1.count"),
                Request.of("get", "sessions.s2.count"),
                Request.of("get", "users.42.name")
        ));
        assertEquals(List.of(Boolean.TRUE, 5L, Boolean.TRUE, Boolean.TRUE, 5L, 10L, "ada"), pipeRes);

        // 4. Kill 1 node and verify automatic failover + idempotent write retry
        Process victim = nodes.get(0);
        victim.destroyForcibly();
        try {
            victim.waitFor(3, java.util.concurrent.TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        // Perform writes across many keys/slots so at least some hit slots previously owned by the killed node
        for (int i = 0; i < 20; i++) {
            String key = "failover.key" + i;
            assertTrue(cluster.set(key, (long) i, SetOptions.builder().consistency("durable").build()));
            assertEquals((long) i, cluster.get(key));
        }

        // Verify previously written data is still intact after failover
        assertEquals("alice", cluster.get("sessions.s1.user"));
        assertEquals("bob", cluster.get("sessions.s2.user"));
        assertEquals(5L, cluster.get("sessions.s1.count"));
        assertEquals("ada", cluster.get("users.42.name"));
    }
}
