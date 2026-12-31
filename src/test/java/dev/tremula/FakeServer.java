package dev.tremula;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Accepts every request, replies with null, and remembers what was on the wire. It is a cluster of one node, too.
 */
final class FakeServer implements AutoCloseable {
    enum Failure {
        TRYAGAIN, DISCONNECT
    }

    final List<List<Object>> requests = new CopyOnWriteArrayList<>();
    /** What happens to the next requests, except those for the topology. */
    final Queue<Failure> failures = new ConcurrentLinkedQueue<>();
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
        while (true) {
            Frame frame = Frame.readFrom(in);
            List<Object> request = (List<Object>) Cbor.decode(frame.getPayload());
            boolean isOurs = request.get(0).equals("cluster.topology") && request.size() == 1;
            if (!isOurs) {
                requests.add(request);
            }
            Failure failure = isOurs ? null : failures.poll();
            if (failure == Failure.DISCONNECT) {
                connection.close();
                return;
            }
            if (frame.isNoReply()) {
                continue;
            }
            Frame reply = failure == Failure.TRYAGAIN
                    ? new Frame(Frame.Type.ERROR, frame.getId(), Cbor.encodeError(new TremulaClientException("TRYAGAIN", "later")))
                    : new Frame(Frame.Type.RESPONSE, frame.getId(), Cbor.encode(isOurs ? topology() : null));
            reply.writeTo(out);
            out.flush();
        }
    }

    private Map<String, Object> topology() {
        List<Object> slots = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            slots.add(Map.of("primary", "n1", "in_sync", List.of()));
        }
        return Map.of("epoch", 1L, "slot_count", 16L, "default_depth", 1L, "rules", Map.of(), "slots", slots,
                "nodes", Map.of("n1", Map.of("name", "n1", "host", "127.0.0.1", "port", (long) port())));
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

    @Override
    public void close() throws IOException {
        socket.close();
        for (Socket connection : connections) {
            connection.close();
        }
    }
}
