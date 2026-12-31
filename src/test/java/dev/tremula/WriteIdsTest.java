package dev.tremula;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

class WriteIdsTest {

    @Test
    void monotonicityAndOldestTracking() {
        WriteIds ids = new WriteIds("sess-1");

        WriteIds.WriteId w1 = ids.take();
        assertEquals("sess-1", w1.session());
        assertEquals(1L, w1.number());
        assertEquals(1L, w1.oldest());

        WriteIds.WriteId w2 = ids.take();
        assertEquals(2L, w2.number());
        assertEquals(1L, w2.oldest());

        WriteIds.WriteId w3 = ids.take();
        assertEquals(3L, w3.number());
        assertEquals(1L, w3.oldest());
        assertEquals(3, ids.unansweredCount());

        // Answer out of order: answering #2 keeps oldest at 1
        ids.answered(w2);
        WriteIds.WriteId w4 = ids.take();
        assertEquals(4L, w4.number());
        assertEquals(1L, w4.oldest());

        // Answering #1 advances oldest to 3
        ids.answered(w1);
        WriteIds.WriteId w5 = ids.take();
        assertEquals(5L, w5.number());
        assertEquals(3L, w5.oldest());

        // Answer remaining
        ids.answered(w3);
        ids.answered(w4);
        ids.answered(w5);
        assertEquals(0, ids.unansweredCount());

        // Next write has oldest == number
        WriteIds.WriteId w6 = ids.take();
        assertEquals(6L, w6.number());
        assertEquals(6L, w6.oldest());
        ids.answered(w6);
    }

    @Test
    void attachPreservesExistingOptions() {
        WriteIds ids = new WriteIds("sess-a");
        WriteIds.WriteId wid = ids.take();

        Request original = Request.of("set", "k", "v", Map.of("ttl_ms", 5000L));
        Request attached = wid.attach(original);

        assertEquals(5000L, attached.getOpts().get("ttl_ms"));
        assertEquals(List.of("sess-a", 1L, 1L), attached.getOpts().get("write_id"));
        // Original request remains untouched
        assertFalse(original.getOpts().containsKey("write_id"));
    }

    @Test
    void threadSafeTakeAndAnswer() throws Exception {
        WriteIds ids = new WriteIds("concurrent-session");
        Set<Long> seen = ConcurrentHashMap.newKeySet();
        int threads = 8;
        int perThread = 200;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                futures.add(pool.submit(() -> {
                    for (int i = 0; i < perThread; i++) {
                        WriteIds.WriteId id = ids.take();
                        assertTrue(seen.add(id.number()), "Duplicate write number: " + id.number());
                        assertTrue(id.oldest() <= id.number());
                        ids.answered(id);
                    }
                }));
            }
            for (Future<?> f : futures) {
                f.get();
            }
        } finally {
            pool.shutdownNow();
        }
        assertEquals(threads * perThread, seen.size());
        assertEquals(0, ids.unansweredCount());
    }
}
