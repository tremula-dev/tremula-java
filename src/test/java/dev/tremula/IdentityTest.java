package dev.tremula;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Parameter;
import java.time.Duration;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class IdentityTest {
    private static final Map<String, Object> ANN = Map.of("user", 17L);
    /** A request with an identity of its own, which must not get through. */
    private static final Request OTHER = Request.of("get", "a.b", null, Map.of("identity", "eve"));

    private FakeServer server;
    private TremulaClient client;
    private TremulaClusterClient cluster;

    @BeforeEach
    void setUp() throws Exception {
        server = new FakeServer();
        client = TremulaClient.connect("127.0.0.1", server.port());
        cluster = TremulaClusterClient.connect("127.0.0.1", server.port());
    }

    @AfterEach
    void tearDown() throws Exception {
        client.close();
        cluster.close();
        server.close();
    }

    @Test
    void everyMethodOfAViewSendsTheIdentity() throws Exception {
        assertTrue(callAll(client.withIdentity(ANN)) > 150);
        assertTrue(callAll(cluster.withIdentity(ANN)) > 150);
    }

    /** Calls all that there is, so that this fails for a new operation that forgets the identity. */
    private int callAll(Object view) throws Exception {
        int count = 0;
        for (Method method : view.getClass().getMethods()) {
            if (method.getDeclaringClass() == Object.class || Modifier.isStatic(method.getModifiers())
                    || method.isBridge() || method.getName().equals("unsubscribe")) {
                continue;
            }
            Object[] arguments = Arrays.stream(method.getParameters()).map(IdentityTest::argument).toArray();
            try {
                method.invoke(view, arguments);
            } catch (InvocationTargetException ignored) {
                // The fake server only replies with null, which many operations don't expect.
            }
            long deadline = System.nanoTime() + 5_000_000_000L;
            while (server.requests.isEmpty() && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            List<List<Object>> sent = server.take();
            assertFalse(sent.isEmpty(), () -> method + " sent nothing");
            for (List<Object> request : sent) {
                assertEquals(ANN, FakeServer.opts(request).get("identity"), () -> method + " sent " + request);
            }
            count++;
        }
        return count;
    }

    private static Object argument(Parameter parameter) {
        Class<?> type = parameter.getType();
        String generic = parameter.getParameterizedType().getTypeName();
        if (type == String.class) return "a.b";
        if (type == byte[].class) return new byte[]{0x50, 0x48, 0, 0, 0, 1};
        if (type == int.class) return 1;
        if (type == long.class) return 1L;
        if (type == double.class) return 1.0;
        if (type == boolean.class) return true;
        if (type == Request.class) return OTHER;
        if (type == Class.class) return String.class;
        if (type == Object.class) return "value";
        if (type == Map.class) return Map.of("identity", "eve");
        if (generic.contains("Request")) return List.of(OTHER);
        if (generic.contains("List<java.util.List") || generic.contains("List<java.util.Map")) return List.of();
        if (type == List.class || type == java.util.Collection.class) return List.of("a.c");
        assertTrue(Set.of(SetOptions.class, PluginOptions.class, Duration.class, Long.class, Double.class).contains(type),
                () -> "What to pass as " + parameter + "?");
        return null;
    }

    @Test
    void aBatchHasTheIdentityAsAWhole() {
        for (TremulaCommands view : List.of(client.withIdentity("ann"), cluster.withIdentity("ann"))) {
            view.batch(List.of(Request.of("set", "a.b", 1L), Request.of("get", "a.b")));
            List<Object> sent = server.take().get(0);
            assertEquals("ann", FakeServer.opts(sent).get("identity"));
            assertEquals(List.of(List.of("set", "a.b", 1L), List.of("get", "a.b")), sent.get(2));
        }
    }

    @Test
    void nobodyIsRefused() {
        for (Object nobody : new Object[]{null, Optional.empty(), Optional.of("ann"), new Object()}) {
            assertThrows(RuntimeException.class, () -> client.withIdentity(nobody));
            assertThrows(RuntimeException.class, () -> cluster.withIdentity(nobody));
        }
        assertThrows(IllegalArgumentException.class, () -> client.withIdentity(null));
        assertThrows(IllegalArgumentException.class, () -> cluster.withIdentity(null));
    }

    @Test
    void falsyIdentitiesAreSomebody() {
        for (Object value : List.of(false, 0L, "", List.of(), Map.of())) {
            client.withIdentity(value).get("a");
            assertEquals(value, FakeServer.opts(server.take().get(0)).get("identity"));
        }
    }

    @Test
    void theIdentityCannotChangeAfterwards() {
        Map<String, Object> user = new HashMap<>(Map.of("roles", new ArrayList<>(List.of("reader"))));
        IdentifiedClient view = client.withIdentity(user);
        user.put("roles", List.of("admin"));
        view.get("a");
        assertEquals(Map.of("roles", List.of("reader")), FakeServer.opts(server.take().get(0)).get("identity"));
    }

    @Test
    void theClientItselfStaysTheApplication() throws Exception {
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            TremulaCommands user = i % 2 == 0 ? client : cluster;
            TremulaCommands view = i % 2 == 0 ? client.withIdentity("u" + i) : cluster.withIdentity("u" + i);
            String name = "u" + i;
            threads.add(new Thread(() -> {
                for (int j = 0; j < 100; j++) {
                    user.get("app.x");
                    view.get(name + ".x");
                }
            }));
        }
        threads.forEach(Thread::start);
        for (Thread thread : threads) {
            thread.join();
        }
        List<List<Object>> sent = server.take();
        assertEquals(1600, sent.size());
        for (List<Object> request : sent) {
            String root = ((String) request.get(1)).split("\\.")[0];
            assertEquals(root.equals("app") ? null : root, FakeServer.opts(request).get("identity"));
        }
    }

    @Test
    void repeatedRequestsKeepIdentityAndWriteId() {
        IdentifiedClusterClient view = cluster.withIdentity(ANN);
        for (FakeServer.Failure failure : List.of(FakeServer.Failure.TRYAGAIN, FakeServer.Failure.DISCONNECT)) {
            server.failures.add(failure);
            view.callMethod("sales.shoes.reserve", Map.of("quantity", 2L));
            List<List<Object>> sent = server.take();
            assertEquals(2, sent.size());
            assertEquals(sent.get(0), sent.get(1));
            assertEquals(ANN, FakeServer.opts(sent.get(1)).get("identity"));
            assertNotNull(FakeServer.opts(sent.get(1)).get("write_id"));

            server.failures.add(failure);
            view.pipeline(List.of(Request.of("get", "a"), Request.of("call", "b.run")));
            for (List<Object> request : server.take()) {
                assertEquals(ANN, FakeServer.opts(request).get("identity"));
                assertEquals(request.get(0).equals("call"), FakeServer.opts(request).containsKey("write_id"));
            }
        }
    }

    @Test
    void aRollBackIsNotRepeated() {
        Request rollBack = Request.of("plugin.attach", null, null, Map.of("pattern", "a.*", "name", "g", "former", true));
        for (FakeServer.Failure failure : List.of(FakeServer.Failure.TRYAGAIN, FakeServer.Failure.DISCONNECT)) {
            server.failures.add(failure);
            assertThrows(TremulaException.class, () -> cluster.pluginRollBack("a.*", "g"));
            assertEquals(1, server.take().size());
            server.failures.add(failure);
            assertThrows(TremulaException.class, () -> cluster.pipeline(List.of(rollBack)));
            assertEquals(1, server.take().size());

            server.failures.add(failure);
            cluster.pluginAttach("a.*", "g");
            assertEquals(2, server.take().size());
        }
    }

    @Test
    void anAnsweredRollBackIsKeptWhileTheOthersAreRepeated() {
        Request rollBack = Request.of("plugin.attach", null, "done", Map.of("former", true));
        Request set = Request.of("set", "a", 1L);
        FakeServer.Failure none = FakeServer.Failure.NONE;
        FakeServer.Failure tryAgain = FakeServer.Failure.TRYAGAIN;
        FakeServer.Failure disconnect = FakeServer.Failure.DISCONNECT;

        for (FakeServer.Failure failure : List.of(tryAgain, disconnect)) {
            server.failures.addAll(List.of(none, failure));
            assertEquals(Arrays.asList("done", null), cluster.pipeline(List.of(rollBack, set)));
            assertEquals(List.of("plugin.attach", "set", "set"), takeOps());
        }
        server.failures.addAll(List.of(tryAgain, none));
        assertEquals(Arrays.asList(null, "done"), cluster.pipeline(List.of(set, rollBack)));
        assertEquals(List.of("set", "plugin.attach", "set"), takeOps());

        // Its own error is final, whatever happens to the others.
        for (FakeServer.Failure other : List.of(none, tryAgain)) {
            server.failures.addAll(List.of(tryAgain, other));
            assertThrows(TremulaClientException.class, () -> cluster.pipeline(List.of(rollBack, set)));
            assertEquals(other == none ? List.of("plugin.attach", "set") : List.of("plugin.attach", "set", "set"), takeOps());
            server.failures.addAll(List.of(other, tryAgain));
            assertThrows(TremulaClientException.class, () -> cluster.pipeline(List.of(set, rollBack)));
            assertEquals(other == none ? List.of("set", "plugin.attach") : List.of("set", "plugin.attach", "set"), takeOps());
        }
        server.failures.add(disconnect);
        assertThrows(TremulaException.class, () -> cluster.pipeline(List.of(rollBack, set)));
        assertEquals(List.of("plugin.attach"), takeOps());

        // It wasn't sent the first time.
        List<Request> many = new ArrayList<>(Collections.nCopies(TremulaClient.MAX_PIPELINE_BATCH, set));
        many.add(rollBack);
        server.failures.add(tryAgain);
        assertEquals("done", cluster.pipeline(many).get(many.size() - 1));
        assertEquals(1, takeOps().stream().filter("plugin.attach"::equals).count());
    }

    /** Otherwise, an earlier change could undo a later one. */
    @Test
    void aPipelineRepeatsNoChangeOfPlugins() {
        FakeServer.Failure none = FakeServer.Failure.NONE;
        FakeServer.Failure tryAgain = FakeServer.Failure.TRYAGAIN;
        Request rollBack = Request.of("plugin.attach", null, null, Map.of("former", true));
        Request set = Request.of("set", "a", 1L);
        for (String op : List.of("plugin.attach", "plugin.detach", "plugin.prune")) {
            Request change = Request.of(op);
            server.failures.addAll(List.of(tryAgain, none, tryAgain));
            assertThrows(TremulaClientException.class, () -> cluster.pipeline(List.of(change, rollBack, set)));
            assertEquals(List.of(op, "plugin.attach", "set", "set"), takeOps());

            server.failures.addAll(List.of(none, none, tryAgain));
            cluster.pipeline(List.of(change, rollBack, set));
            assertEquals(List.of(op, "plugin.attach", "set", "set"), takeOps());

            server.failures.add(FakeServer.Failure.DISCONNECT);
            assertThrows(TremulaException.class, () -> cluster.pipeline(List.of(change, set)));
            assertEquals(List.of(op), takeOps());
        }
    }

    @Test
    void thePluginRequestsOfAPipelineGoToOneNodeInTheirOrder() throws Exception {
        try (FakeServer other = new FakeServer()) {
            server.nodes = other.nodes = List.of(server, other);
            try (TremulaClusterClient two = TremulaClusterClient.connect("127.0.0.1", server.port())) {
                List<Request> requests = new ArrayList<>();
                List<Object> values = new ArrayList<>();
                for (int i = 0; i < 20; i++) {
                    String op = List.of("plugin.put", "plugin.attach", "plugin.detach", "plugin.list", "plugin.prune").get(i % 5);
                    requests.add(Request.of(op, null, (long) i));
                    requests.add(Request.of("get", keyOf(two, i % 2)));
                    values.add((long) i);
                }
                two.pipeline(requests);
                List<List<Object>> all = new ArrayList<>();
                for (FakeServer node : server.nodes) {
                    List<List<Object>> sent = node.take().stream().filter(request -> request.get(0).toString().startsWith("plugin.")).toList();
                    assertTrue(sent.isEmpty() || sent.size() == 20);
                    all.addAll(sent);
                }
                assertEquals(values, all.stream().map(request -> request.get(2)).toList());
            }
        }
    }

    private List<Object> takeOps() {
        return server.take().stream().map(request -> request.get(0)).toList();
    }

    /** It is closed while its second attempt is encoded. */
    @Test
    void onlyWhatCertainlyWasNotSentClaimsThat() throws Exception {
        for (String op : List.of("get", "set", "pipeline")) {
            TremulaClusterClient closing = TremulaClusterClient.connect("127.0.0.1", server.port());
            AtomicBoolean armed = new AtomicBoolean();
            server.hooks.add(() -> armed.set(true));
            server.failures.add(FakeServer.Failure.TRYAGAIN);
            List<Object> value = onSize(() -> {
                if (armed.get()) {
                    closing.close();
                }
            });
            Request request = Request.of(op.equals("get") ? "get" : "set", "a", value);
            assertSentBefore(() -> {
                if (op.equals("pipeline")) {
                    closing.pipeline(List.of(request));
                } else {
                    closing.call(request);
                }
            });
            assertThrows(NotSentException.class, () -> closing.call(request));
            assertThrows(NotSentException.class, () -> closing.pipeline(List.of(request)));
        }
    }

    @Test
    void whatWasSentToAnotherNodeCountsToo() throws Exception {
        try (FakeServer other = new FakeServer()) {
            server.nodes = other.nodes = List.of(server, other);
            TremulaClusterClient two = TremulaClusterClient.connect("127.0.0.1", server.port());
            Request here = Request.of("get", keyOf(two, 0));
            String there = keyOf(two, 1);
            two.pipeline(List.of(here, Request.of("get", there)));
            server.take();
            List<Object> value = onSize(() -> {
                try {
                    while (server.requests.isEmpty()) {
                        Thread.sleep(1);
                    }
                } catch (InterruptedException ex) {
                    throw new AssertionError(ex);
                }
                two.close();
            });
            assertSentBefore(() -> two.pipeline(List.of(here, Request.of("set", there, value))));
            assertThrows(NotSentException.class, () -> two.pipeline(List.of(here, Request.of("get", there))));
        }
    }

    private static void assertSentBefore(Executable action) {
        TremulaException error = assertThrows(TremulaException.class, action);
        assertFalse(error instanceof NotSentException);
        assertInstanceOf(NotSentException.class, error.getCause());
    }

    /** An empty list that does something when it is encoded. */
    private static List<Object> onSize(Runnable hook) {
        return new AbstractList<>() {
            @Override
            public Object get(int index) {
                throw new IndexOutOfBoundsException();
            }

            @Override
            public int size() {
                hook.run();
                return 0;
            }
        };
    }

    @Test
    void nothingConnectsAgainAfterClose() throws Exception {
        List<Consumer<TremulaClusterClient>> all = List.of(
                c -> c.call(Request.of("get", "a")),
                c -> c.call(Request.of("set", "a", 1L)),
                c -> c.pipeline(List.of(Request.of("get", "a"), Request.of("set", "a", 1L))),
                TremulaClusterClient::refresh);
        for (Consumer<TremulaClusterClient> action : all.subList(0, 3)) {
            TremulaClusterClient closing = TremulaClusterClient.connect("127.0.0.1", server.port());
            closing.call(Request.of("get", "a"));
            int before = server.connectionCount();
            server.hooks.add(closing::close);
            server.failures.add(FakeServer.Failure.TRYAGAIN);
            assertThrows(RuntimeException.class, () -> action.accept(closing));
            for (Consumer<TremulaClusterClient> later : all) {
                assertThrows(RuntimeException.class, () -> later.accept(closing));
            }
            Thread.sleep(100);
            assertEquals(before, server.connectionCount());
        }
    }

    /** The other node certainly hasn't got its request, but that says nothing about the roll back. */
    @Test
    void aRollBackIsNotRepeatedBecauseOfAnotherNode() throws Exception {
        try (FakeServer other = new FakeServer()) {
            server.nodes = other.nodes = List.of(server, other);
            try (TremulaClusterClient two = TremulaClusterClient.connect("127.0.0.1", server.port())) {
                String here = keyOf(two, 0);
                String there = keyOf(two, 1);
                two.pipeline(List.of(Request.of("get", here), Request.of("get", there)));
                server.take();
                AtomicBoolean done = new AtomicBoolean();
                // Encoded after the connection was chosen, and before it is used.
                List<Object> value = new AbstractList<>() {
                    @Override
                    public Object get(int index) {
                        throw new IndexOutOfBoundsException();
                    }

                    @Override
                    public int size() {
                        if (done.compareAndSet(false, true)) {
                            try {
                                other.disconnect();
                                Thread.sleep(200);
                            } catch (IOException | InterruptedException ex) {
                                throw new AssertionError(ex);
                            }
                        }
                        return 0;
                    }
                };
                server.failures.add(FakeServer.Failure.DISCONNECT);
                // The path only decides where it goes.
                Request rollBack = Request.of("plugin.attach", here, null, Map.of("former", true));
                assertThrows(TremulaException.class, () -> two.pipeline(List.of(rollBack, Request.of("set", there, value))));
                assertTrue(done.get());
                assertEquals(1, server.take().stream().filter(request -> request.get(0).equals("plugin.attach")).count());
            }
        }
    }

    private static String keyOf(TremulaClusterClient client, int node) {
        return IntStream.range(0, 100).mapToObj(i -> "k" + i)
                .filter(key -> client.getRouter().routeSlot(key) % 2 == node).findFirst().orElseThrow();
    }

    @Test
    void aPipelineOfWhichSomethingWasSentDoesNotClaimOtherwise() {
        List<Request> requests = new AbstractList<>() {
            @Override
            public Request get(int index) {
                if (index == TremulaClient.MAX_PIPELINE_BATCH) {
                    client.close();
                }
                return Request.of("get", "a");
            }

            @Override
            public int size() {
                return TremulaClient.MAX_PIPELINE_BATCH + 1;
            }
        };
        TremulaException error = assertThrows(TremulaException.class, () -> client.pipeline(requests));
        assertFalse(error instanceof NotSentException);
        assertInstanceOf(NotSentException.class, error.getCause());
        assertEquals(TremulaClient.MAX_PIPELINE_BATCH, server.take().size());
        assertThrows(NotSentException.class, () -> client.pipeline(List.of(Request.of("get", "a"))));
    }

    @Test
    void onlyWhatIsGivenIsSent() {
        client.pluginAttach("a.*", "g");
        client.pluginAttach("a.*", "g", PluginOptions.builder().component("c").settings("s").report(false)
                .instructions(5).isolated(false).force(true).build());
        List<List<Object>> sent = server.take();
        assertEquals(Map.of("pattern", "a.*", "name", "g"), FakeServer.opts(sent.get(0)));
        assertEquals(Map.of("pattern", "a.*", "name", "g", "component", "c", "settings", "s", "mode", "enforce",
                "instructions", 5L, "isolated", false, "force", true), FakeServer.opts(sent.get(1)));

        client.callMethod("a.run");
        assertEquals(List.of("call", "a.run"), server.take().get(0));
    }
}
