package dev.tremula;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;

class RequestBugsTest {
    @Test
    void aPipelineThatCannotBeEncodedKeepsNoIds() throws Exception {
        try (FakeServer server = new FakeServer();
             TremulaClient client = TremulaClient.connect("127.0.0.1", server.port())) {
            List<Request> requests = new ArrayList<>(Collections.nCopies(16_383, Request.of("get", "a")));
            requests.add(Request.of("set", "a", new Object()));
            // Five of these would need more ids than there are.
            for (int i = 0; i < 5; i++) {
                assertThrows(ProtocolException.class, () -> client.pipeline(requests));
            }
            assertNull(client.get("a"));
        }
    }

    @Test
    void bloomAddTakesEachItemOfACollection() throws Exception {
        try (FakeServer server = new FakeServer();
             TremulaClient client = TremulaClient.connect("127.0.0.1", server.port())) {
            assertThrows(NullPointerException.class, () -> client.bloomAdd("a", List.of("x", "y")));
            assertEquals(List.of("bloom.add", "a", List.of("x", "y")), server.take().get(0));
        }
    }

    @Test
    void aRequestThatIsTooLargeKeepsNoIds() throws Exception {
        try (FakeServer server = new FakeServer();
             TremulaClient client = TremulaClient.connect("127.0.0.1", server.port())) {
            Request large = Request.of("set", "a", new byte[Frame.MAX_FRAME_BYTES]);
            assertThrows(ProtocolException.class, () -> client.call(large));
            useIdsFromTheStart(client);
            assertThrows(ProtocolException.class, () -> client.pipeline(List.of(large)));
            useIdsFromTheStart(client);
            client.get("a");
            assertEquals(2, NEXT_ID.getInt(client));
        }
    }

    @Test
    void theIdOfAnInterruptedRequestIsNotReusedBeforeItsReply() throws Exception {
        List<Consumer<TremulaClient>> kinds = List.of(
                client -> client.call(echo("first")),
                client -> client.pipeline(List.of(echo("first"))));
        for (Consumer<TremulaClient> kind : kinds) {
            try (FakeServer server = new FakeServer();
                 TremulaClient client = TremulaClient.connect("127.0.0.1", server.port())) {
                interrupt(server, () -> kind.accept(client));
                useIdsFromTheStart(client);
                assertEquals("second", client.call(echo("second")));
                // Now it is free.
                useIdsFromTheStart(client);
                assertEquals("third", client.call(echo("third")));
                assertEquals(2, NEXT_ID.getInt(client));
            }
        }
    }

    @Test
    void anInterruptedSubscriptionIsEndedOnceItHasStarted() throws Exception {
        try (FakeServer server = new FakeServer();
             TremulaClient client = TremulaClient.connect("127.0.0.1", server.port())) {
            interrupt(server, () -> client.watch("a"));
            server.take();
            useIdsFromTheStart(client);
            assertEquals("second", client.call(echo("second")));
            until(() -> server.requests.size() == 2);
            assertEquals(Arrays.asList("unsubscribe", null, 1L), server.take().get(1));
        }
    }

    /** The fake server replies with its value. */
    private static Request echo(String value) {
        return Request.of("plugin.attach", null, value);
    }

    /** Interrupts it while it waits for a reply, which comes just before the next one. */
    private static void interrupt(FakeServer server, Runnable action) throws Exception {
        server.failures.add(FakeServer.Failure.LATE);
        AtomicReference<Throwable> error = new AtomicReference<>();
        Thread thread = new Thread(action);
        thread.setUncaughtExceptionHandler((ignored, ex) -> error.set(ex));
        thread.start();
        until(() -> !server.requests.isEmpty());
        thread.interrupt();
        thread.join(5_000);
        assertInstanceOf(TremulaException.class, error.get());
        assertInstanceOf(InterruptedException.class, error.get().getCause());
    }

    private static void until(BooleanSupplier condition) throws InterruptedException {
        for (int i = 0; !condition.getAsBoolean() && i < 500; i++) {
            Thread.sleep(10);
        }
        assertTrue(condition.getAsBoolean());
    }

    private static final Field NEXT_ID;

    static {
        try {
            NEXT_ID = TremulaClient.class.getDeclaredField("nextId");
            NEXT_ID.setAccessible(true);
        } catch (NoSuchFieldException ex) {
            throw new AssertionError(ex);
        }
    }

    /** As if all other ids had been used in the meantime. */
    private static void useIdsFromTheStart(TremulaClient client) throws IllegalAccessException {
        NEXT_ID.setInt(client, 1);
    }
}
