package dev.tremula;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class ProtocolVectorsTest {
    private static final HexFormat HEX = HexFormat.of();

    private static byte[] hex(String s) {
        return HEX.parseHex(s.replace(" ", ""));
    }

    private static String toHex(byte[] bytes) {
        return HEX.formatHex(bytes);
    }

    @Test
    void vector01_requestPing() {
        byte[] expected = hex("11 00 0001 00000006 816470696e67");
        Frame encoded = new Frame(Frame.Type.REQUEST, 1, Request.of("ping").encode());
        assertEquals(toHex(expected), toHex(encoded.encode()));

        Frame decoded = Frame.decode(expected);
        assertEquals(Frame.Type.REQUEST, decoded.getType());
        assertEquals(Frame.FLAG_NONE, decoded.getFlags());
        assertEquals(1, decoded.getId());
        assertEquals(List.of("ping"), Cbor.decode(decoded.getPayload()));
    }

    @Test
    void vector02_responsePong() {
        byte[] expected = hex("12 00 0001 00000005 64706f6e67");
        Frame encoded = new Frame(Frame.Type.RESPONSE, 1, Cbor.encode("pong"));
        assertEquals(toHex(expected), toHex(encoded.encode()));

        Frame decoded = Frame.decode(expected);
        assertEquals(Frame.Type.RESPONSE, decoded.getType());
        assertEquals(1, decoded.getId());
        assertEquals("pong", Cbor.decode(decoded.getPayload()));
    }

    @Test
    void vector03_requestGet() {
        byte[] expected = hex("11 00 0002 00000016 82636765747073657373696f6e732e73312e75736572");
        Frame encoded = new Frame(Frame.Type.REQUEST, 2, Request.of("get", "sessions.s1.user").encode());
        assertEquals(toHex(expected), toHex(encoded.encode()));

        Frame decoded = Frame.decode(expected);
        assertEquals(Frame.Type.REQUEST, decoded.getType());
        assertEquals(2, decoded.getId());
        assertEquals(List.of("get", "sessions.s1.user"), Cbor.decode(decoded.getPayload()));
    }

    @Test
    void vector04_requestSetWithTtl() {
        byte[] expected = hex("11 00 0003 0000001f 84637365746d73657373696f6e732e73312e6e05a16674746c5f6d7319ea60");
        Request req = Request.of("set", "sessions.s1.n", 5L, Map.of("ttl_ms", 60_000L));
        Frame encoded = new Frame(Frame.Type.REQUEST, 3, req.encode());
        assertEquals(toHex(expected), toHex(encoded.encode()));

        Frame decoded = Frame.decode(expected);
        assertEquals(Frame.Type.REQUEST, decoded.getType());
        assertEquals(3, decoded.getId());
        assertEquals(List.of("set", "sessions.s1.n", 5L, Map.of("ttl_ms", 60_000L)), Cbor.decode(decoded.getPayload()));
    }

    @Test
    void vector05_responseTrue() {
        byte[] expected = hex("12 00 0003 00000001 f5");
        Frame encoded = new Frame(Frame.Type.RESPONSE, 3, Cbor.encode(true));
        assertEquals(toHex(expected), toHex(encoded.encode()));

        Frame decoded = Frame.decode(expected);
        assertEquals(Frame.Type.RESPONSE, decoded.getType());
        assertEquals(3, decoded.getId());
        assertEquals(Boolean.TRUE, Cbor.decode(decoded.getPayload()));
    }

    @Test
    void vector06_requestExpireWithNullValue() {
        byte[] expected = hex("11 00 0004 00000016 84666578706972656161f6a16674746c5f6d731903e8");
        Request req = Request.of("expire", "a", null, Map.of("ttl_ms", 1_000L));
        Frame encoded = new Frame(Frame.Type.REQUEST, 4, req.encode());
        assertEquals(toHex(expected), toHex(encoded.encode()));

        Frame decoded = Frame.decode(expected);
        assertEquals(Frame.Type.REQUEST, decoded.getType());
        assertEquals(4, decoded.getId());
        List<?> payload = (List<?>) Cbor.decode(decoded.getPayload());
        assertEquals(4, payload.size());
        assertEquals("expire", payload.get(0));
        assertEquals("a", payload.get(1));
        assertNull(payload.get(2));
        assertEquals(Map.of("ttl_ms", 1_000L), payload.get(3));
    }

    @Test
    void vector07_requestNoReplyIncr() {
        byte[] expected = hex("11 01 0000 0000000b 8264696e63726468697473");
        Frame encoded = new Frame(Frame.Type.REQUEST, 0, Request.of("incr", "hits").encode(), Frame.FLAG_NO_REPLY);
        assertEquals(toHex(expected), toHex(encoded.encode()));

        Frame decoded = Frame.decode(expected);
        assertEquals(Frame.Type.REQUEST, decoded.getType());
        assertTrue(decoded.isNoReply());
        assertEquals(0, decoded.getId());
        assertEquals(List.of("incr", "hits"), Cbor.decode(decoded.getPayload()));
    }

    @Test
    void vector08_errorWrongType() {
        byte[] expected = hex("13 00 0005 00000023 a264636f64656957524f4e4754595045676d6573736167656a6e6f742061206c697374");
        Frame encoded = new Frame(Frame.Type.ERROR, 5, Cbor.encodeError(new WrongTypeException("not a list")));
        assertEquals(toHex(expected), toHex(encoded.encode()));

        Frame decoded = Frame.decode(expected);
        assertEquals(Frame.Type.ERROR, decoded.getType());
        assertEquals(5, decoded.getId());
        TremulaClientException err = Cbor.decodeError(decoded.getPayload());
        assertInstanceOf(WrongTypeException.class, err);
        assertEquals("WRONGTYPE", err.getCode());
        assertEquals("not a list", err.getDetail());
    }

    @Test
    void vector09_requestWatch() {
        byte[] expected = hex("11 00 0006 00000009 826577617463686161");
        Frame encoded = new Frame(Frame.Type.REQUEST, 6, Request.of("watch", "a").encode());
        assertEquals(toHex(expected), toHex(encoded.encode()));

        Frame decoded = Frame.decode(expected);
        assertEquals(Frame.Type.REQUEST, decoded.getType());
        assertEquals(6, decoded.getId());
        assertEquals(List.of("watch", "a"), Cbor.decode(decoded.getPayload()));
    }

    @Test
    void vector10_responseWatchAck() {
        byte[] expected = hex("12 00 0006 00000008 a164706174686161");
        Frame encoded = new Frame(Frame.Type.RESPONSE, 6, Cbor.encode(Map.of("path", "a")));
        assertEquals(toHex(expected), toHex(encoded.encode()));

        Frame decoded = Frame.decode(expected);
        assertEquals(Frame.Type.RESPONSE, decoded.getType());
        assertEquals(6, decoded.getId());
        assertEquals(Map.of("path", "a"), Cbor.decode(decoded.getPayload()));
    }

    @Test
    void vector11_pushWatchChange() {
        byte[] expected = hex("14 00 0006 00000030 a5646b696e64657761746368656576656e74666368616e6765626f7063736574647061746863612e626576616c756501");
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("kind", "watch");
        event.put("event", "change");
        event.put("op", "set");
        event.put("path", "a.b");
        event.put("value", 1L);
        Frame encoded = new Frame(Frame.Type.PUSH, 6, Cbor.encode(event));
        assertEquals(toHex(expected), toHex(encoded.encode()));

        Frame decoded = Frame.decode(expected);
        assertEquals(Frame.Type.PUSH, decoded.getType());
        assertFalse(decoded.isEndOfStream());
        assertEquals(6, decoded.getId());
        assertEquals(event, Cbor.decode(decoded.getPayload()));
    }

    @Test
    void vector12_pushWatchEndOfStream() {
        byte[] expected = hex("14 08 0006 0000002e a4646b696e64657761746368656576656e7466636c6f7365646470617468616166726561736f6e666c6167676564");
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("kind", "watch");
        event.put("event", "closed");
        event.put("path", "a");
        event.put("reason", "lagged");
        Frame encoded = new Frame(Frame.Type.PUSH, 6, Cbor.encode(event), Frame.FLAG_END_OF_STREAM);
        assertEquals(toHex(expected), toHex(encoded.encode()));

        Frame decoded = Frame.decode(expected);
        assertEquals(Frame.Type.PUSH, decoded.getType());
        assertTrue(decoded.isEndOfStream());
        assertEquals(6, decoded.getId());
        assertEquals(event, Cbor.decode(decoded.getPayload()));
    }

    @Test
    void vector13_responseSetTag258() {
        byte[] expected = hex("12 00 0007 0000000f d90102826161fb3ff8000000000000");
        Set<Object> set = new LinkedHashSet<>();
        set.add("a");
        set.add(1.5d);
        Frame encoded = new Frame(Frame.Type.RESPONSE, 7, Cbor.encode(set));
        assertEquals(toHex(expected), toHex(encoded.encode()));

        Frame decoded = Frame.decode(expected);
        assertEquals(Frame.Type.RESPONSE, decoded.getType());
        assertEquals(7, decoded.getId());
        assertEquals(set, Cbor.decode(decoded.getPayload()));
    }

    @Test
    void vector14_responseTimeTag0() {
        byte[] expected = hex("12 00 0008 00000021 c0781e323032362d30312d30325430333a30343a30352e3030303030303030305a");
        Instant ts = Instant.parse("2026-01-02T03:04:05Z");
        Frame encoded = new Frame(Frame.Type.RESPONSE, 8, Cbor.encode(ts));
        assertEquals(toHex(expected), toHex(encoded.encode()));

        Frame decoded = Frame.decode(expected);
        assertEquals(Frame.Type.RESPONSE, decoded.getType());
        assertEquals(8, decoded.getId());
        assertEquals(ts, Cbor.decode(decoded.getPayload()));
    }

    @Test
    void cborEdgeCasesAndStrictRejections() {
        // Int64 boundaries
        assertEquals(0L, Cbor.decode(Cbor.encode(0L)));
        assertEquals(-1L, Cbor.decode(Cbor.encode(-1L)));
        assertEquals(Long.MAX_VALUE, Cbor.decode(Cbor.encode(Long.MAX_VALUE)));
        assertEquals(Long.MIN_VALUE, Cbor.decode(Cbor.encode(Long.MIN_VALUE)));

        // Undefined (0xf7) decodes as null
        assertNull(Cbor.decode(new byte[]{(byte) 0xf7}));

        // Half float (0xf9 0x3e 0x00 = 1.5, 0xf9 0xbc 0x00 = -1.0, subnormal 0xf9 0x00 0x01)
        assertEquals(1.5d, Cbor.decode(hex("f93e00")));
        assertEquals(-1.0d, Cbor.decode(hex("f9bc00")));
        assertEquals(Math.scalb(1.0d, -24), Cbor.decode(hex("f90001")));
        assertEquals(Double.POSITIVE_INFINITY, Cbor.decode(hex("f97c00")));
        assertTrue(Double.isNaN((Double) Cbor.decode(hex("f97e00"))));

        // Single float (0xfa 0x3fc00000 = 1.5)
        assertEquals(1.5d, Cbor.decode(hex("fa3fc00000")));

        // Tag 1 epoch seconds (int and float)
        assertEquals(Instant.ofEpochSecond(1_700_000_000L), Cbor.decode(hex("c11a6553f100")));
        Instant frac = (Instant) Cbor.decode(hex("c1fb41d954fc40200000"));
        assertEquals(1_700_000_000L, frac.getEpochSecond());
        assertEquals(500_000_000, frac.getNano());

        // Bytes round-trip
        byte[] raw = new byte[]{0x50, 0x48, 0, 0, 0, 1};
        assertArrayEquals(raw, (byte[]) Cbor.decode(Cbor.encode(raw)));

        // Reject indefinite lengths (0x9f = indefinite array, 0xbf = indefinite map, 0x7f = indefinite text)
        assertThrows(ProtocolException.class, () -> Cbor.decode(hex("9fff")));
        assertThrows(ProtocolException.class, () -> Cbor.decode(hex("bfff")));
        assertThrows(ProtocolException.class, () -> Cbor.decode(hex("7fff")));

        // Reject unsupported tag (tag 2)
        assertThrows(ProtocolException.class, () -> Cbor.decode(hex("c24101")));

        // Reject trailing bytes
        assertThrows(ProtocolException.class, () -> Cbor.decode(hex("f5f4")));

        // Reject duplicate map keys
        assertThrows(ProtocolException.class, () -> Cbor.decode(hex("a2616101616102")));

        // Reject invalid UTF-8
        assertThrows(ProtocolException.class, () -> Cbor.decode(hex("62c328")));

        // Reject invalid frame version and flags
        assertThrows(ProtocolException.class, () -> Frame.decode(hex("21 00 0001 00000001 f5")));
        assertThrows(ProtocolException.class, () -> Frame.decode(hex("12 01 0001 00000001 f5")));
        assertThrows(ProtocolException.class, () -> new Frame(Frame.Type.REQUEST, 1, new byte[0], Frame.FLAG_NO_REPLY));
    }

    @Test
    void unixDomainSocketFullDuplexRoundTrip() throws Exception {
        Path tempDir = Files.createTempDirectory("tremula-unix-test");
        Path socketPath = tempDir.resolve("test.sock");
        ServerSocketChannel server = ServerSocketChannel.open(StandardProtocolFamily.UNIX);
        server.bind(UnixDomainSocketAddress.of(socketPath));

        Thread serverThread = new Thread(() -> {
            try (SocketChannel conn = server.accept()) {
                // Read 1 Request frame and reply with Response "pong"
                ByteBuffer header = ByteBuffer.allocate(Frame.HEADER_SIZE);
                while (header.hasRemaining()) {
                    if (conn.read(header) < 0) return;
                }
                header.flip();
                byte[] hBytes = new byte[Frame.HEADER_SIZE];
                header.get(hBytes);
                int id = ((hBytes[2] & 0xff) << 8) | (hBytes[3] & 0xff);
                int len = ((hBytes[4] & 0xff) << 24)
                        | ((hBytes[5] & 0xff) << 16)
                        | ((hBytes[6] & 0xff) << 8)
                        | (hBytes[7] & 0xff);
                ByteBuffer payload = ByteBuffer.allocate(len);
                while (payload.hasRemaining()) {
                    if (conn.read(payload) < 0) return;
                }
                Frame resp = new Frame(Frame.Type.RESPONSE, id, Cbor.encode("pong"));
                ByteBuffer out = ByteBuffer.wrap(resp.encode());
                while (out.hasRemaining()) {
                    conn.write(out);
                }
            } catch (IOException ignored) {
            }
        });
        serverThread.setDaemon(true);
        serverThread.start();

        try (TremulaClient client = TremulaClient.unix(socketPath.toString())) {
            assertEquals("pong", client.ping());
        } finally {
            server.close();
            Files.deleteIfExists(socketPath);
            Files.deleteIfExists(tempDir);
        }
    }
}
