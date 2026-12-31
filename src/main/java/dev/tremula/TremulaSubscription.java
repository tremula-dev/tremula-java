package dev.tremula;

import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A live push subscription opened by {@link TremulaClient#watch}, {@link TremulaClient#streamFollow},
 * or {@link TremulaClient#liveQuery}.
 *
 * <p>Backed by a bounded {@link BlockingQueue}. Closing the subscription (or calling {@link TremulaClient#unsubscribe})
 * unsubscribes on the server and wakes any blocked receivers.
 */
public final class TremulaSubscription implements AutoCloseable {
    private static final Object CLOSED_SENTINEL = new Object();
    private static final Object NULL_SENTINEL = new Object();

    private final int id;
    private final String path;
    private final int bufferSize;
    private final BlockingQueue<Object> queue;
    private final TremulaClient client;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicBoolean lagged = new AtomicBoolean(false);
    private volatile Object ack;
    private volatile boolean drained = false;

    TremulaSubscription(int id, String path, int bufferSize, TremulaClient client) {
        if (bufferSize < 1) {
            throw new IllegalArgumentException("bufferSize must be >= 1");
        }
        this.id = id;
        this.path = path;
        this.bufferSize = bufferSize;
        // Reserve one extra slot so CLOSED_SENTINEL can always be enqueued without blocking.
        this.queue = new LinkedBlockingQueue<>(bufferSize + 1);
        this.client = client;
    }

    public int getId() {
        return id;
    }

    public String getPath() {
        return path;
    }

    public Object getAck() {
        return ack;
    }

    public boolean isClosed() {
        return closed.get();
    }

    public boolean isLagged() {
        return lagged.get();
    }

    /**
     * Blocks until the next push event arrives, or returns {@code null} once the subscription has closed and drained.
     */
    public Object receive() {
        if (drained) {
            return null;
        }
        try {
            Object item = queue.take();
            if (item == CLOSED_SENTINEL) {
                drained = true;
                return null;
            }
            return item == NULL_SENTINEL ? null : item;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TremulaException("Interrupted while waiting for subscription event", e);
        }
    }

    /**
     * Waits up to {@code timeout} for the next push event, returning {@code null} on timeout or once closed and drained.
     */
    public Object receive(Duration timeout) {
        if (drained) {
            return null;
        }
        try {
            long nanos = timeout != null ? Math.max(0L, timeout.toNanos()) : 0L;
            Object item = queue.poll(nanos, TimeUnit.NANOSECONDS);
            if (item == null) {
                return null;
            }
            if (item == CLOSED_SENTINEL) {
                drained = true;
                return null;
            }
            return item == NULL_SENTINEL ? null : item;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TremulaException("Interrupted while waiting for subscription event", e);
        }
    }

    void setAck(Object ack) {
        this.ack = ack;
    }

    /**
     * Non-blocking delivery called strictly from the client's reader thread.
     * Returns {@code false} when the local buffer overflowed and the subscription was marked lagged.
     */
    boolean deliver(Object event) {
        if (closed.get()) {
            return true;
        }
        if (queue.size() >= bufferSize) {
            lagged.set(true);
            markClosed();
            return false;
        }
        queue.offer(event == null ? NULL_SENTINEL : event);
        return true;
    }

    void markClosed() {
        if (closed.compareAndSet(false, true)) {
            queue.offer(CLOSED_SENTINEL);
        }
    }

    @Override
    public void close() {
        if (client != null && !closed.get()) {
            try {
                client.unsubscribe(this);
            } catch (RuntimeException ignored) {
                // Connection may already be closed.
            }
        }
        markClosed();
    }
}
