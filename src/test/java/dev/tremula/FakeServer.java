package dev.tremula;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Accepts every request, replies with null (or its value to plugin.attach), and remembers what was on the wire. It is a cluster of one node, too.
 */
final class FakeServer implements AutoCloseable {
    enum Failure {
        NONE, TRYAGAIN, DISCONNECT,
        /** The reply comes just before the next one. */
        LATE
    }

    final List<List<Object>> requests = new CopyOnWriteArrayList<>();
    /** What happens to the next requests, except those for the topology. */
    final Queue<Failure> failures = new ConcurrentLinkedQueue<>();
    /** All nodes of the cluster, which have every other slot. */
    volatile List<FakeServer> nodes = List.of(this);
    /** Runs before the next reply. */
    final Queue<Runnable> hooks = new ConcurrentLinkedQueue<>();
    private final ServerSocket socket;
    private final List<Socket> connections = new CopyOnWriteArrayList<>();

    FakeServer() throws IOException {
        socket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        start(() -> {
            while (true) {
                Socket connection = socket.accept();
                connections.add(connection);
                start(() -> serve(connection));
            }
        });
    }

    int port() {
        return socket.getLocalPort();
    }

    List<List<Object>> take() {
        List<List<Object>> taken = new ArrayList<>(requests);
        requests.clear();
        return taken;
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> opts(List<Object> request) {
        return request.size() > 3 ? (Map<String, Object>) request.get(3) : Map.of();
    }

    @SuppressWarnings("unchecked")
    private void serve(Socket connection) throws IOException {
        InputStream in = new BufferedInputStream(connection.getInputStream());
        OutputStream out = connection.getOutputStream();
        List<Frame> late = new ArrayList<>();
        while (true) {
            Frame frame = Frame.readFrom(in);
            List<Object> request = (List<Object>) Cbor.decode(frame.getPayload());
            boolean isOurs = request.get(0).equals("cluster.topology") && request.size() == 1;
            if (!isOurs) {
                requests.add(request);
            }
            Failure failure = isOurs ? null : failures.poll();
            Runnable hook = isOurs ? null : hooks.poll();
            if (hook != null) {
                hook.run();
            }
            if (failure == Failure.DISCONNECT) {
                connection.close();
                return;
            }
            if (frame.isNoReply()) {
                continue;
            }
            Frame reply = failure == Failure.TRYAGAIN
                    ? new Frame(Frame.Type.ERROR, frame.getId(), Cbor.encodeError(new TremulaClientException("TRYAGAIN", "later")))
                    : new Frame(Frame.Type.RESPONSE, frame.getId(), Cbor.encode(isOurs ? topology() : answer(request)));
            if (failure == Failure.LATE) {
                late.add(reply);
                continue;
            }
            late.add(reply);
            for (Frame next : late) {
                next.writeTo(out);
            }
            late.clear();
            out.flush();
        }
    }

    int connectionCount() {
        return connections.size();
    }

    private static Object answer(List<Object> request) {
        return request.get(0).equals("plugin.attach") && request.size() > 2 ? request.get(2) : null;
    }

    private Map<String, Object> topology() {
        List<Object> slots = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            slots.add(Map.of("primary", "n" + i % nodes.size(), "in_sync", List.of()));
        }
        Map<String, Object> infos = new HashMap<>();
        for (int i = 0; i < nodes.size(); i++) {
            infos.put("n" + i, Map.of("name", "n" + i, "host", "127.0.0.1", "port", (long) nodes.get(i).port()));
        }
        return Map.of("epoch", 1L, "slot_count", 16L, "default_depth", 1L, "rules", Map.of(), "slots", slots,
                "nodes", infos);
    }

    private interface Work {
        void run() throws IOException;
    }

    private static void start(Work work) {
        Thread thread = new Thread(() -> {
            try {
                work.run();
            } catch (IOException | ProtocolException ignored) {
                // Somebody has closed the connection.
            }
        });
        thread.setDaemon(true);
        thread.start();
    }

    void disconnect() throws IOException {
        for (Socket connection : connections) {
            connection.close();
        }
    }

    @Override
    public void close() throws IOException {
        socket.close();
        disconnect();
    }
}
