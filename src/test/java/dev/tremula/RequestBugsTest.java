package dev.tremula;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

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
}
