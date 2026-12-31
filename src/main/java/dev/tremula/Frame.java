package dev.tremula;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Objects;

/**
 * 8-byte big-endian wire protocol frame for Tremula v1.
 *
 * <pre>
 * Byte 0:     (version &lt;&lt; 4) | type   (version = 1)
 * Byte 1:     flags
 * Bytes 2-3:  id (uint16 big-endian)
 * Bytes 4-7:  payload length (uint32 big-endian, max 64 MiB)
 * Bytes 8..:  CBOR payload
 * </pre>
 */
public final class Frame {
    public static final int PROTOCOL_VERSION = 1;
    public static final int HEADER_SIZE = 8;
    public static final int MAX_FRAME_BYTES = 64 * 1024 * 1024;
    public static final int CONNECTION_ID = 0;

    public static final int FLAG_NONE = 0x00;
    public static final int FLAG_NO_REPLY = 0x01;
    public static final int FLAG_FORWARDED = 0x04;
    public static final int FLAG_END_OF_STREAM = 0x08;

    public enum Type {
        REQUEST(1, FLAG_NO_REPLY | FLAG_FORWARDED),
        RESPONSE(2, FLAG_NONE),
        ERROR(3, FLAG_NONE),
        PUSH(4, FLAG_END_OF_STREAM);

        private final int code;
        private final int allowedFlags;

        Type(int code, int allowedFlags) {
            this.code = code;
            this.allowedFlags = allowedFlags;
        }

        public int code() {
            return code;
        }

        public int allowedFlags() {
            return allowedFlags;
        }

        public static Type fromCode(int code) {
            return switch (code) {
                case 1 -> REQUEST;
                case 2 -> RESPONSE;
                case 3 -> ERROR;
                case 4 -> PUSH;
                default -> throw new ProtocolException("Unknown frame type: " + code);
            };
        }
    }

    private final Type type;
    private final int flags;
    private final int id;
    private final byte[] payload;

    public Frame(Type type, int id, byte[] payload, int flags) {
        this.type = Objects.requireNonNull(type, "type");
        if (id < 0 || id > 0xffff) {
            throw new ProtocolException("Frame id out of uint16 range: " + id);
        }
        if ((flags & ~type.allowedFlags()) != 0) {
            throw new ProtocolException("Invalid flags 0x" + Integer.toHexString(flags & 0xff) + " on " + type + " frame");
        }
        if (type == Type.REQUEST && (flags & FLAG_NO_REPLY) != 0 && id != CONNECTION_ID) {
            throw new ProtocolException("NO_REPLY request must use id 0, got " + id);
        }
        this.payload = payload != null ? payload : new byte[0];
        if (this.payload.length > MAX_FRAME_BYTES) {
            throw new ProtocolException("Frame payload of " + this.payload.length + " bytes exceeds limit of " + MAX_FRAME_BYTES);
        }
        this.id = id;
        this.flags = flags;
    }

    public Frame(Type type, int id, byte[] payload) {
        this(type, id, payload, FLAG_NONE);
    }

    public Type getType() {
        return type;
    }

    public int getFlags() {
        return flags;
    }

    public int getId() {
        return id;
    }

    public byte[] getPayload() {
        return payload;
    }

    public boolean isNoReply() {
        return (flags & FLAG_NO_REPLY) != 0;
    }

    public boolean isForwarded() {
        return (flags & FLAG_FORWARDED) != 0;
    }

    public boolean isEndOfStream() {
        return (flags & FLAG_END_OF_STREAM) != 0;
    }

    public byte[] encode() {
        byte[] out = new byte[HEADER_SIZE + payload.length];
        writeHeader(out, 0);
        if (payload.length > 0) {
            System.arraycopy(payload, 0, out, HEADER_SIZE, payload.length);
        }
        return out;
    }

    public void writeTo(OutputStream out) throws IOException {
        byte[] header = new byte[HEADER_SIZE];
        writeHeader(header, 0);
        out.write(header);
        if (payload.length > 0) {
            out.write(payload);
        }
    }

    private void writeHeader(byte[] dest, int offset) {
        dest[offset] = (byte) ((PROTOCOL_VERSION << 4) | type.code());
        dest[offset + 1] = (byte) flags;
        dest[offset + 2] = (byte) (id >>> 8);
        dest[offset + 3] = (byte) id;
        int len = payload.length;
        dest[offset + 4] = (byte) (len >>> 24);
        dest[offset + 5] = (byte) (len >>> 16);
        dest[offset + 6] = (byte) (len >>> 8);
        dest[offset + 7] = (byte) len;
    }

    public static Frame decode(byte[] data) {
        if (data == null || data.length < HEADER_SIZE) {
            throw new ProtocolException("Frame shorter than 8-byte header");
        }
        Header header = decodeHeader(data, 0);
        if (data.length != HEADER_SIZE + header.payloadLen) {
            throw new ProtocolException("Frame byte length mismatch: expected "
                    + (HEADER_SIZE + header.payloadLen) + ", got " + data.length);
        }
        byte[] payload = new byte[header.payloadLen];
        if (header.payloadLen > 0) {
            System.arraycopy(data, HEADER_SIZE, payload, 0, header.payloadLen);
        }
        return new Frame(header.type, header.id, payload, header.flags);
    }

    public static Frame readFrom(InputStream in) throws IOException {
        byte[] headerBuf = new byte[HEADER_SIZE];
        readFully(in, headerBuf, 0, HEADER_SIZE);
        Header header = decodeHeader(headerBuf, 0);
        byte[] payload = new byte[header.payloadLen];
        if (header.payloadLen > 0) {
            readFully(in, payload, 0, header.payloadLen);
        }
        return new Frame(header.type, header.id, payload, header.flags);
    }

    private static Header decodeHeader(byte[] buf, int offset) {
        int b0 = buf[offset] & 0xff;
        int version = b0 >>> 4;
        if (version != PROTOCOL_VERSION) {
            throw new ProtocolException("Unsupported wire protocol version: " + version);
        }
        Type type = Type.fromCode(b0 & 0x0f);
        int flags = buf[offset + 1] & 0xff;
        if ((flags & ~type.allowedFlags()) != 0) {
            throw new ProtocolException("Invalid flags 0x" + Integer.toHexString(flags) + " on " + type + " frame");
        }
        int id = ((buf[offset + 2] & 0xff) << 8) | (buf[offset + 3] & 0xff);
        long payloadLen = ((buf[offset + 4] & 0xffL) << 24)
                | ((buf[offset + 5] & 0xffL) << 16)
                | ((buf[offset + 6] & 0xffL) << 8)
                | (buf[offset + 7] & 0xffL);
        if (payloadLen > MAX_FRAME_BYTES) {
            throw new ProtocolException("Frame payload of " + payloadLen + " bytes exceeds limit of " + MAX_FRAME_BYTES);
        }
        return new Header(type, flags, id, (int) payloadLen);
    }

    private static void readFully(InputStream in, byte[] dest, int offset, int length) throws IOException {
        int read = 0;
        while (read < length) {
            int n = in.read(dest, offset + read, length - read);
            if (n < 0) {
                throw new EOFException("Connection closed");
            }
            read += n;
        }
    }

    private record Header(Type type, int flags, int id, int payloadLen) {
    }
}
