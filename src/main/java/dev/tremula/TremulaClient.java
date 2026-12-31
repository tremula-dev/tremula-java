package dev.tremula;

import javax.net.ssl.SNIHostName;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.file.Path;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe, multiplexed binary CBOR client for Tremula.
 *
 * <p>A single background daemon reader thread demultiplexes {@code Response}, {@code Error},
 * and {@code Push} frames strictly by request ID, allowing concurrent requests, pipelines,
 * and live subscriptions over a single connection.
 */
public final class TremulaClient extends TremulaConnection implements TremulaOperations {
    public static final int DEFAULT_PORT = 7420;
    public static final int MAX_PIPELINE_BATCH = 16_384;
    private static final int IO_BUFFER_SIZE = 16 * 1024;
    private static final AtomicInteger CLIENT_COUNTER = new AtomicInteger(0);

    private final Closeable transport;
    private final InputStream in;
    private final OutputStream out;

    private final ReentrantLock writeLock = new ReentrantLock();
    private final ReentrantLock stateLock = new ReentrantLock();

    private int nextId = 1;
    private final Map<Integer, CompletableFuture<Frame>> pending = new HashMap<>();
    private final Map<Integer, TremulaSubscription> subscriptions = new HashMap<>();
    private volatile boolean closed = false;
    private volatile String closeReason = null;
    private volatile Throwable closeCause = null;

    private TremulaClient(Closeable transport, InputStream in, OutputStream out) {
        this.transport = transport;
        this.in = new BufferedInputStream(in, IO_BUFFER_SIZE);
        this.out = new BufferedOutputStream(out, IO_BUFFER_SIZE);
        Thread reader = new Thread(this::readerLoop, "tremula-reader-" + CLIENT_COUNTER.incrementAndGet());
        reader.setDaemon(true);
        reader.start();
    }

    public static TremulaClient connect(String host, int port) {
        return builder().host(host).port(port).build();
    }

    public static TremulaClient connect(String host, int port, String token) {
        return builder().host(host).port(port).token(token).build();
    }

    public static TremulaClient unix(String socketPath) {
        return builder().unixPath(socketPath).build();
    }

    public static TremulaClient unix(String socketPath, String token) {
        return builder().unixPath(socketPath).token(token).build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public boolean isClosed() {
        return closed;
    }

    @Override
    public void close() {
        shutDown("Client is closed", null);
    }

    /**
     * This client on behalf of somebody who uses the application, such as {@code Map.of("user", 17)}. What that means is up
     * to the gates (see {@code guides/GATES.md} of the server). It uses the same connection, and can't close it.
     *
     * <pre>{@code
     * client.withIdentity(session.userId()).get("orders.17");
     * }</pre>
     *
     * @param identity anything that {@link Cbor} can encode, except {@code null}
     * @throws IllegalArgumentException if there is no identity: a request without one is from the application itself, which
     *                                  may do everything that its token allows
     */
    public IdentifiedClient withIdentity(Object identity) {
        return new IdentifiedClient(this, identity);
    }

    // --- Core RPC, Prepared Paths, No-Reply & Pipelining ---

    @Override
    public Object call(Request request, boolean forwarded, Duration timeout) {
        Objects.requireNonNull(request, "request");
        int flags = forwarded ? Frame.FLAG_FORWARDED : Frame.FLAG_NONE;
        CompletableFuture<Frame> future = new CompletableFuture<>();
        byte[] payload = encode(request);
        int id = registerSingle(future, null);

        try {
            writeFrames(List.of(new Frame(Frame.Type.REQUEST, id, payload, flags)));
        } catch (RuntimeException ex) {
            // Either nothing was written, or the connection is closed.
            stateLock.lock();
            try {
                pending.remove(id);
            } finally {
                stateLock.unlock();
            }
            throw ex;
        }
        // From here on, the id is in use until the reply has come, even if nobody waits for it anymore.
        return unwrapFrame(awaitFuture(future, timeout));
    }

    /** Before an id is taken and anything is written, because a value that can't be encoded must not affect other requests. */
    private static byte[] encode(Request request) {
        byte[] payload = request.encode();
        if (payload.length > Frame.MAX_FRAME_BYTES) {
            throw new ProtocolException("Frame payload of " + payload.length + " bytes exceeds limit of " + Frame.MAX_FRAME_BYTES);
        }
        return payload;
    }

    @Override
    void sendNoReply(Request request) {
        if (closed) {
            throw new NotSentException(closeReason != null ? closeReason : "Connection closed", closeCause);
        }
        Frame frame = new Frame(Frame.Type.REQUEST, Frame.CONNECTION_ID, request.encode(), Frame.FLAG_NO_REPLY);
        writeFrames(List.of(frame));
    }

    @Override
    public List<Object> pipeline(List<Request> requests) {
        Objects.requireNonNull(requests, "requests");
        if (requests.isEmpty()) {
            return Collections.emptyList();
        }
        List<Outcome> outcomes = pipelineOutcomes(requests);
        List<Object> results = new ArrayList<>(outcomes.size());
        for (Outcome outcome : outcomes) {
            RuntimeException error = outcome.error();
            if (error instanceof NotSentException && !results.isEmpty()) {
                // The requests before this one were sent.
                throw new TremulaException("Pipeline was interrupted: " + error.getMessage(), new IOException(error.getMessage(), error));
            }
            if (error != null) {
                throw error;
            }
            results.add(outcome.value());
        }
        return results;
    }

    /** What came of one request of a pipeline: a value, or its own error. */
    record Outcome(Object value, RuntimeException error) {
    }

    /**
     * Like {@link #pipeline(List)}, but tells the requests that were answered from those that failed, and from those that
     * certainly weren't sent, which have a {@link NotSentException}.
     */
    List<Outcome> pipelineOutcomes(List<Request> requests) {
        List<Outcome> outcomes = new ArrayList<>(requests.size());
        RuntimeException failure = null;
        while (failure == null && outcomes.size() < requests.size()) {
            int offset = outcomes.size();
            int count = Math.min(MAX_PIPELINE_BATCH, requests.size() - offset);
            try {
                failure = pipelineBatch(requests, offset, count, outcomes);
            } catch (RuntimeException ex) {
                failure = ex;
                outcomes.addAll(Collections.nCopies(count, new Outcome(null, ex)));
            }
        }
        int left = requests.size() - outcomes.size();
        if (left > 0) {
            NotSentException error = new NotSentException("A request before this one failed: " + failure.getMessage(), failure);
            outcomes.addAll(Collections.nCopies(left, new Outcome(null, error)));
        }
        return outcomes;
    }

    /** Returns the first error, if any. */
    private RuntimeException pipelineBatch(List<Request> requests, int offset, int count, List<Outcome> outcomes) {
        List<byte[]> payloads = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            payloads.add(encode(requests.get(offset + i)));
        }
        List<CompletableFuture<Frame>> futures = new ArrayList<>(count);
        int[] ids = registerBatch(count, futures);
        List<Frame> frames = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            frames.add(new Frame(Frame.Type.REQUEST, ids[i], payloads.get(i), Frame.FLAG_NONE));
        }
        try {
            writeFrames(frames);
        } catch (RuntimeException ex) {
            shutDown("Pipeline was interrupted: " + ex.getMessage(), ex);
            throw ex;
        }
        RuntimeException first = null;
        for (CompletableFuture<Frame> future : futures) {
            try {
                outcomes.add(new Outcome(unwrapFrame(awaitFuture(future, null)), null));
            } catch (RuntimeException ex) {
                outcomes.add(new Outcome(null, ex));
                if (first == null) {
                    first = ex;
                }
            }
        }
        return first;
    }

    // --- Live Push Subscriptions ---

    @Override
    TremulaSubscription subscribe(Request request, int bufferSize, boolean forwarded) {
        int flags = forwarded ? Frame.FLAG_FORWARDED : Frame.FLAG_NONE;
        CompletableFuture<Frame> replyFuture = new CompletableFuture<>();
        byte[] payload = encode(request);
        String subPath = request.getPath() != null ? request.getPath() : ".";

        int id;
        TremulaSubscription sub;
        stateLock.lock();
        try {
            if (closed) {
                throw new NotSentException(closeReason != null ? closeReason : "Connection closed", closeCause);
            }
            id = allocateSingleIdLocked();
            sub = new TremulaSubscription(id, subPath, bufferSize, this);
            pending.put(id, replyFuture);
            subscriptions.put(id, sub);
        } finally {
            stateLock.unlock();
        }

        try {
            writeFrames(List.of(new Frame(Frame.Type.REQUEST, id, payload, flags)));
        } catch (RuntimeException ex) {
            // Either nothing was written, or the connection is closed.
            stateLock.lock();
            try {
                pending.remove(id);
                if (subscriptions.get(id) == sub) {
                    subscriptions.remove(id);
                }
            } finally {
                stateLock.unlock();
            }
            sub.markClosed();
            throw ex;
        }

        try {
            sub.setAck(unwrapFrame(awaitFuture(replyFuture, null)));
            return sub;
        } catch (RuntimeException ex) {
            sub.markClosed();
            abandon(sub, replyFuture);
            throw ex;
        }
    }

    /**
     * Ends a subscription that nobody has got. Its id stays in use until the server has replied, and until it is unsubscribed
     * if the reply is that it has started.
     */
    private void abandon(TremulaSubscription sub, CompletableFuture<Frame> reply) {
        reply.thenAccept(frame -> {
            if (frame.getType() != Frame.Type.ERROR) {
                unsubscribeInBackground(sub);
                return;
            }
            stateLock.lock();
            try {
                subscriptions.remove(sub.getId(), sub);
            } finally {
                stateLock.unlock();
            }
        });
    }

    private void unsubscribeInBackground(TremulaSubscription sub) {
        Thread thread = new Thread(() -> {
            try {
                unsubscribe(sub);
            } catch (RuntimeException ignored) {
                // The connection is closed.
            }
        }, "tremula-unsub-" + sub.getId());
        thread.setDaemon(true);
        thread.start();
    }

    @Override
    public boolean unsubscribe(TremulaSubscription sub) {
        Objects.requireNonNull(sub, "sub");
        stateLock.lock();
        try {
            if (subscriptions.get(sub.getId()) != sub) {
                return false;
            }
        } finally {
            stateLock.unlock();
        }

        boolean wasActive = Boolean.TRUE.equals(call(Request.of("unsubscribe", null, (long) sub.getId(), null)));
        stateLock.lock();
        try {
            if (subscriptions.get(sub.getId()) == sub) {
                subscriptions.remove(sub.getId());
            }
        } finally {
            stateLock.unlock();
        }
        sub.markClosed();
        return wasActive;
    }

    // --- Internal Multiplexing & IO ---

    private int registerSingle(CompletableFuture<Frame> future, TremulaSubscription sub) {
        stateLock.lock();
        try {
            if (closed) {
                throw new NotSentException(closeReason != null ? closeReason : "Connection closed", closeCause);
            }
            int id = allocateSingleIdLocked();
            pending.put(id, future);
            if (sub != null) {
                subscriptions.put(id, sub);
            }
            return id;
        } finally {
            stateLock.unlock();
        }
    }

    private int[] registerBatch(int count, List<CompletableFuture<Frame>> futures) {
        stateLock.lock();
        try {
            if (closed) {
                throw new NotSentException(closeReason != null ? closeReason : "Connection closed", closeCause);
            }
            int[] ids = new int[count];
            for (int i = 0; i < count; i++) {
                int id = allocateSingleIdLocked();
                CompletableFuture<Frame> f = new CompletableFuture<>();
                ids[i] = id;
                futures.add(f);
                pending.put(id, f);
            }
            return ids;
        } finally {
            stateLock.unlock();
        }
    }

    private int allocateSingleIdLocked() {
        int start = nextId;
        int candidate = start;
        for (int tries = 0; tries < 65_535; tries++) {
            if (candidate > 65_535) {
                candidate = 1;
            }
            if (!pending.containsKey(candidate) && !subscriptions.containsKey(candidate)) {
                nextId = (candidate == 65_535) ? 1 : (candidate + 1);
                return candidate;
            }
            candidate++;
        }
        throw new TremulaException("No free request ids on this connection");
    }

    private void writeFrames(List<Frame> frames) {
        writeLock.lock();
        try {
            if (closed) {
                throw new NotSentException(closeReason != null ? closeReason : "Connection closed", closeCause);
            }
            for (Frame frame : frames) {
                frame.writeTo(out);
            }
            out.flush();
        } catch (IOException ex) {
            shutDown(ex.getMessage() != null ? ex.getMessage() : "Write failed", ex);
            throw new TremulaException("Write failed: " + ex.getMessage(), ex);
        } finally {
            writeLock.unlock();
        }
    }

    private Frame awaitFuture(CompletableFuture<Frame> future, Duration timeout) {
        try {
            if (timeout != null) {
                return future.get(timeout.toNanos(), TimeUnit.NANOSECONDS);
            }
            return future.get();
        } catch (TimeoutException ex) {
            SocketTimeoutException ste = new SocketTimeoutException("No reply within " + timeout.toMillis() + " ms");
            shutDown(ste.getMessage(), ste);
            throw new TremulaException(ste.getMessage(), ste);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new TremulaException("Interrupted while awaiting response", ex);
        } catch (ExecutionException ex) {
            Throwable cause = ex.getCause();
            if (cause instanceof RuntimeException re) {
                throw re;
            }
            throw new TremulaException(cause != null ? cause.getMessage() : "Request failed", cause);
        }
    }

    private Object unwrapFrame(Frame frame) {
        if (frame.getType() == Frame.Type.ERROR) {
            throw Cbor.decodeError(frame.getPayload());
        }
        return Cbor.decode(frame.getPayload());
    }

    private void readerLoop() {
        try {
            while (!closed) {
                Frame frame = Frame.readFrom(in);
                switch (frame.getType()) {
                    case RESPONSE, ERROR -> {
                        if (frame.getId() == Frame.CONNECTION_ID) {
                            TremulaClientException err = Cbor.decodeError(frame.getPayload());
                            shutDown("Server closed the connection: " + err.getMessage(), new IOException(err.getMessage(), err));
                            return;
                        }
                        deliverReply(frame);
                    }
                    case PUSH -> deliverPush(frame);
                    case REQUEST -> throw new ProtocolException("Unexpected Request frame from server");
                }
            }
        } catch (Throwable t) {
            shutDown(t.getMessage() != null ? t.getMessage() : "Connection closed", t);
        }
    }

    private void deliverReply(Frame frame) {
        CompletableFuture<Frame> future;
        stateLock.lock();
        try {
            future = pending.remove(frame.getId());
        } finally {
            stateLock.unlock();
        }
        if (future != null) {
            future.complete(frame);
        }
    }

    private void deliverPush(Frame frame) {
        TremulaSubscription sub;
        stateLock.lock();
        try {
            sub = frame.isEndOfStream()
                    ? subscriptions.remove(frame.getId())
                    : subscriptions.get(frame.getId());
        } finally {
            stateLock.unlock();
        }
        if (sub == null) {
            return;
        }
        Object event = Cbor.decode(frame.getPayload());
        boolean delivered = sub.deliver(event);
        if (frame.isEndOfStream()) {
            sub.markClosed();
        } else if (!delivered) {
            unsubscribeInBackground(sub);
        }
    }

    private void shutDown(String reason, Throwable cause) {
        List<CompletableFuture<Frame>> toFail;
        List<TremulaSubscription> toClose;
        stateLock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            closeReason = reason;
            closeCause = cause;
            toFail = new ArrayList<>(pending.values());
            pending.clear();
            toClose = new ArrayList<>(subscriptions.values());
            subscriptions.clear();
        } finally {
            stateLock.unlock();
        }

        Throwable ioCause = (cause instanceof IOException || cause instanceof ProtocolException)
                ? cause
                : new IOException(reason, cause);
        TremulaException failure = (cause instanceof ProtocolException pe)
                ? pe
                : new TremulaException(reason, ioCause);
        for (CompletableFuture<Frame> f : toFail) {
            f.completeExceptionally(failure);
        }
        for (TremulaSubscription sub : toClose) {
            sub.markClosed();
        }
        try {
            transport.close();
        } catch (IOException ignored) {
        }
    }

    // --- Builder & Transport Opening ---

    public static final class Builder {
        private String host = "127.0.0.1";
        private int port = DEFAULT_PORT;
        private String unixPath;
        private String token;
        private boolean tls = false;
        private SSLContext sslContext;
        private String tlsName;
        private Duration connectTimeout;

        private Builder() {
        }

        public Builder host(String host) {
            this.host = Objects.requireNonNull(host, "host");
            return this;
        }

        public Builder port(int port) {
            this.port = port;
            return this;
        }

        public Builder unixPath(String unixPath) {
            this.unixPath = Objects.requireNonNull(unixPath, "unixPath");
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

        public Builder tlsName(String tlsName) {
            this.tlsName = tlsName;
            return this;
        }

        public Builder connectTimeout(Duration connectTimeout) {
            this.connectTimeout = connectTimeout;
            return this;
        }

        public TremulaClient build() {
            TremulaClient client;
            try {
                if (unixPath != null) {
                    client = openUnix(unixPath);
                } else {
                    client = openTcp(host, port, tls, sslContext, tlsName, connectTimeout);
                }
            } catch (IOException ex) {
                throw new TremulaException("Failed to connect: " + ex.getMessage(), ex);
            }

            if (token != null && !token.isEmpty()) {
                try {
                    client.auth(token);
                } catch (RuntimeException ex) {
                    client.close();
                    throw ex;
                }
            }
            return client;
        }
    }

    private static TremulaClient openTcp(
            String host,
            int port,
            boolean tls,
            SSLContext sslContext,
            String tlsName,
            Duration connectTimeout
    ) throws IOException {
        int timeoutMs = connectTimeout != null ? (int) Math.min(Integer.MAX_VALUE, Math.max(1L, connectTimeout.toMillis())) : 0;
        Socket socket = new Socket();
        socket.setTcpNoDelay(true);
        try {
            socket.connect(new InetSocketAddress(host, port), timeoutMs);
            if (!tls) {
                return new TremulaClient(socket, socket.getInputStream(), socket.getOutputStream());
            }
            SSLContext ctx = sslContext != null ? sslContext : SSLContext.getDefault();
            SSLSocketFactory factory = ctx.getSocketFactory();
            SSLSocket sslSocket = (SSLSocket) factory.createSocket(socket, host, port, true);
            SSLParameters params = sslSocket.getSSLParameters();
            params.setEndpointIdentificationAlgorithm("HTTPS");
            String sni = (tlsName != null && !tlsName.isEmpty()) ? tlsName : host;
            if (isDnsHostname(sni)) {
                params.setServerNames(List.of(new SNIHostName(sni)));
            }
            sslSocket.setSSLParameters(params);
            if (timeoutMs > 0) {
                sslSocket.setSoTimeout(timeoutMs);
            }
            sslSocket.startHandshake();
            if (timeoutMs > 0) {
                sslSocket.setSoTimeout(0);
            }
            return new TremulaClient(sslSocket, sslSocket.getInputStream(), sslSocket.getOutputStream());
        } catch (NoSuchAlgorithmException ex) {
            socket.close();
            throw new IOException("Default SSLContext unavailable", ex);
        } catch (IOException | RuntimeException ex) {
            try {
                socket.close();
            } catch (IOException ignored) {
            }
            throw ex;
        }
    }

    private static TremulaClient openUnix(String socketPath) throws IOException {
        SocketChannel channel = SocketChannel.open(StandardProtocolFamily.UNIX);
        try {
            channel.connect(UnixDomainSocketAddress.of(Path.of(socketPath)));
            return new TremulaClient(channel, new ChannelInputStream(channel), new ChannelOutputStream(channel));
        } catch (IOException | RuntimeException ex) {
            try {
                channel.close();
            } catch (IOException ignored) {
            }
            throw ex;
        }
    }

    private static boolean isDnsHostname(String host) {
        if (host == null || host.isEmpty() || host.indexOf(':') >= 0) {
            return false;
        }
        // Reject IPv4 dotted quads
        boolean allDigitsAndDots = true;
        for (int i = 0; i < host.length(); i++) {
            char c = host.charAt(i);
            if ((c < '0' || c > '9') && c != '.') {
                allDigitsAndDots = false;
                break;
            }
        }
        return !allDigitsAndDots;
    }

    /**
     * Full-duplex InputStream over a blocking {@link SocketChannel} that avoids {@code Channels.newOutputStream}'s
     * blockingLock contention with concurrent writers.
     */
    private static final class ChannelInputStream extends InputStream {
        private final SocketChannel channel;

        ChannelInputStream(SocketChannel channel) {
            this.channel = channel;
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            int n = read(one, 0, 1);
            return n < 0 ? -1 : (one[0] & 0xff);
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (len == 0) {
                return 0;
            }
            return channel.read(ByteBuffer.wrap(b, off, len));
        }
    }

    private static final class ChannelOutputStream extends OutputStream {
        private final SocketChannel channel;

        ChannelOutputStream(SocketChannel channel) {
            this.channel = channel;
        }

        @Override
        public void write(int b) throws IOException {
            write(new byte[]{(byte) b}, 0, 1);
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            ByteBuffer buf = ByteBuffer.wrap(b, off, len);
            while (buf.hasRemaining()) {
                channel.write(buf);
            }
        }
    }
}
