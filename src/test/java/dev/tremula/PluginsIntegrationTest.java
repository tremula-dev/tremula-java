package dev.tremula;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Gates, methods and plugins with a cluster of two nodes, by a connection to one of them and by the cluster client.
 */
class PluginsIntegrationTest {
    private static final List<Process> nodes = new ArrayList<>();
    private static Path directory;
    private static TremulaClient client;
    private static TremulaClusterClient cluster;
    private static String gatekeeper;

    @BeforeAll
    static void setUp() throws Exception {
        Path binary = TremulaClientIntegrationTest.resolveBinary();
        Assumptions.assumeTrue(Files.isExecutable(binary), "Skipping: tremula binary not found at " + binary);
        directory = Files.createTempDirectory("tremula-java-plugins-");
        List<TremulaClusterClient.HostPort> seeds = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            int port = TremulaClientIntegrationTest.findFreePort();
            seeds.add(new TremulaClusterClient.HostPort("127.0.0.1", port));
            nodes.add(TremulaClientIntegrationTest.startServer(List.of(binary.toString(), "--port=" + port, "--workers=2",
                    "--slots=16", "--store=file://" + directory, "--no-journal", "--shard-depth=orders=2",
                    "--shard-depth=probe=2", "--shard-depth=users=2", "--allow-unauthenticated")));
            TremulaClientIntegrationTest.waitUntilReady(port, null);
        }
        client = TremulaClient.connect("127.0.0.1", seeds.get(0).port());
        cluster = TremulaClusterClient.connect(seeds);
        long deadline = System.currentTimeMillis() + 15_000L;
        while (cluster.getNodes().size() < 2) {
            assertTrue(System.currentTimeMillis() < deadline, "The nodes haven't found each other");
            Thread.sleep(100);
            cluster.refresh();
        }
        assertEquals(2L, client.clusterUpgrade().get("format"));

        gatekeeper = client.pluginPut(resource("gatekeeper.wasm"));
        client.pluginAttach("orders.*", "rules", PluginOptions.builder().component(gatekeeper).settings(settings("rules")).build());
        client.pluginAttach("probe.*", "probe", PluginOptions.builder().component(client.pluginPut(resource("probe.wasm"))).build());
    }

    @AfterAll
    static void tearDown() throws IOException {
        if (client != null) {
            client.close();
        }
        if (cluster != null) {
            cluster.close();
        }
        nodes.forEach(TremulaClientIntegrationTest::stopProcess);
        if (directory != null) {
            try (Stream<Path> walk = Files.walk(directory)) {
                walk.sorted(Comparator.reverseOrder()).forEach(path -> path.toFile().delete());
            }
        }
    }

    private static byte[] resource(String name) throws IOException {
        try (InputStream in = PluginsIntegrationTest.class.getResourceAsStream("/objects/" + name)) {
            return in.readAllBytes();
        }
    }

    private static String settings(String text) {
        return client.pluginPut(text.getBytes(StandardCharsets.UTF_8));
    }

    private static TremulaCommands app(String kind) {
        return kind.equals("client") ? client : cluster;
    }

    private static TremulaCommands user(String kind, String name) {
        return kind.equals("client") ? client.withIdentity(name) : cluster.withIdentity(name);
    }

    private static TremulaClientException assertCode(String code, Executable action) {
        TremulaClientException error = assertThrows(TremulaClientException.class, action);
        assertEquals(code, error.getCode(), error.getMessage());
        assertFalse(error.getDetail().isEmpty());
        return error;
    }

    @ParameterizedTest
    @ValueSource(strings = {"client", "cluster"})
    void gatesDecideAboutUsersButNotTheApplication(String kind) {
        TremulaCommands app = app(kind);
        TremulaCommands ann = user(kind, "ann");
        TremulaCommands bob = user(kind, "bob");
        for (int i = 0; i < 6; i++) {
            String path = "orders." + kind + i;
            assertTrue(app.set(path, Map.of("state", "new", "owner", "ann", "secret", 7L)));
            assertEquals(7L, ann.get(path + ".secret", "primary"));
            assertEquals(7L, app.get(path + ".secret", "primary"));
            assertTrue(ann.set(path + ".note", "mine"));

            assertCode("DENIED", () -> bob.get(path + ".secret", "primary"));
            assertCode("DENIED", () -> bob.set(path + ".note", "his"));
            List<Request> ops = List.of(Request.of("set", path + ".note", "his"));
            assertCode("DENIED", () -> bob.batch(ops));
            assertCode("DENIED", () -> bob.pipeline(ops));
            // An identity of a single request doesn't help.
            assertCode("DENIED", () -> bob.call("set", path + ".note", "his", Map.of("identity", "ann")));

            assertEquals("mine", app.get(path + ".note", "primary"));
            assertEquals(Boolean.TRUE, ann.batch(ops).get("committed"));
            assertEquals(List.of(true), ann.pipeline(ops));
            assertTrue(assertCode("REFUSED", () -> app.set(path + ".state", "sent")).getDetail().startsWith("transition"));
        }
        assertCode("NOPERM", () -> ann.pluginList());
    }

    @ParameterizedTest
    @ValueSource(strings = {"client", "cluster"})
    void methodsAreCalled(String kind) {
        TremulaCommands app = app(kind);
        assertEquals(1L, app.callMethod("probe." + kind + ".incr"));
        assertEquals(2L, app.callMethod("probe." + kind + ".incr", null, "eventual"));
        assertEquals(2L, app.get("probe." + kind + ".number", "primary"));
        assertEquals(Map.of("a", 1L), app.callMethod("probe." + kind + ".echo", Map.of("a", 1L)));
        assertNull(app.callMethod("probe." + kind + ".who"));
        assertEquals("bob", user(kind, "bob").callMethod("probe." + kind + ".who"));
        assertEquals(List.of(3L, 4L), app.pipeline(List.of(
                Request.of("call", "probe." + kind + ".incr"), Request.of("call", "probe." + kind + ".incr"))));
    }

    @ParameterizedTest
    @ValueSource(strings = {"watch", "live_query", "stream"})
    void subscriptionsOnlyShowWhatIsAllowed(String kind) {
        String path = "orders.sub_" + kind;
        client.set(path, Map.of("state", "new", "owner", "ann"));
        client.streamAdd(path + ".secret", "first");
        IdentifiedClient ann = client.withIdentity("ann");
        IdentifiedClient bob = client.withIdentity("bob");
        String secret = path + ".secret";
        assertCode("DENIED", () -> open(bob, kind, secret));
        try (TremulaSubscription sub = open(ann, kind, secret)) {
            if (kind.equals("live_query")) {
                assertEquals("initial", event(sub).get("event"));
            }
            client.streamAdd(secret, "second");
            assertNotNull(event(sub));
        }

        if (kind.equals("watch")) {
            // Changes that somebody may not see are left out.
            try (TremulaSubscription sub = bob.watch("orders")) {
                client.set(secret, "third");
                client.set("orders.public_" + kind, Map.of("state", "new"));
                assertEquals("orders.public_" + kind, event(sub).get("path"));
                assertTrue(bob.unsubscribe(sub));
            }
        }
    }

    private static TremulaSubscription open(IdentifiedClient view, String kind, String path) {
        return switch (kind) {
            case "watch" -> view.watch(path);
            case "live_query" -> view.liveQuery(path);
            default -> view.streamFollow(path);
        };
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> event(TremulaSubscription sub) {
        Map<String, Object> event = (Map<String, Object>) sub.receive(Duration.ofSeconds(5));
        assertNotNull(event, "There was no event");
        return event;
    }

    @ParameterizedTest
    @ValueSource(strings = {"client", "cluster"})
    void pluginsAreAttachedAndDetached(String kind) {
        TremulaCommands app = app(kind);
        app.set("users." + kind, Map.of("name", 1L));
        String component = app.pluginPut(readGatekeeper());
        assertEquals(gatekeeper, component);
        String settings = app.pluginPut("name".getBytes(StandardCharsets.UTF_8));
        PluginOptions.Builder options = PluginOptions.builder().component(component).settings(settings);

        assertCode("BADPLUGIN", () -> app.pluginAttach("users.*", "names", PluginOptions.builder().component(component).build()));
        assertCode("INVALIDDATA", () -> app.pluginAttach("users.*", "names", options.build()));
        assertEquals(Boolean.TRUE, app.pluginAttach("users.*", "names", options.report(true).build()).get("changed"));
        assertTrue(app.set("users." + kind + ".name", 2L));

        Map<String, Object> check = app.gateCheck("users", 5);
        assertEquals(1L, check.get("refused"));
        assertEquals("users." + kind, ((Map<?, ?>) ((List<?>) check.get("problems")).get(0)).get("path"));
        assertEquals(List.of(), app.gateCheck(".", 0).get("problems"));
        assertTrue((Long) app.gateCheck().get("checked") >= 1L);

        app.pluginAttach("users.*", "names", PluginOptions.builder().report(false).force(true).build());
        assertCode("REFUSED", () -> app.set("users." + kind + ".name", 3L));
        assertTrue(app.pluginList().toString().contains("names"));
        assertEquals(Boolean.TRUE, app.pluginRollBack("users.*", "names").get("changed"));
        assertTrue(app.set("users." + kind + ".name", 3L));

        assertEquals(Boolean.TRUE, app.pluginDetach("users.*", "names").get("changed"));
        assertFalse(app.pluginList().toString().contains("names"));
        assertEquals(List.of(settings), app.pluginPrune());
        app.del("users." + kind);
    }

    private static byte[] readGatekeeper() {
        try {
            return resource("gatekeeper.wasm");
        } catch (IOException ex) {
            throw new AssertionError(ex);
        }
    }
}
