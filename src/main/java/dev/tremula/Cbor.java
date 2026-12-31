package dev.tremula;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Self-contained encoder and decoder for Tremula's restricted RFC 8949 CBOR profile.
 *
 * <p>Supported Java types:
 * <ul>
 *   <li>{@code null} ({@code 0xf6}; {@code 0xf7} undefined decoded as {@code null})</li>
 *   <li>{@link Boolean}</li>
 *   <li>{@link Long}, {@link Integer}, {@link Short}, {@link Byte} (decoded as {@link Long})</li>
 *   <li>{@link Double}, {@link Float} (encoded as IEEE 754 float64; half/single/double decoded as {@link Double})</li>
 *   <li>{@code byte[]} (major 2, definite length)</li>
 *   <li>{@link String} (major 3, UTF-8, definite length)</li>
 *   <li>{@link List} (major 4, definite length)</li>
 *   <li>{@link Map} with {@link String} keys (major 5, definite length)</li>
 *   <li>{@link Set} (Tag 258 wrapping an array)</li>
 *   <li>{@link Instant} (Tag 0 RFC 3339 UTC string; Tag 1 epoch seconds also accepted on decode)</li>
 * </ul>
 */
public final class Cbor {
    public static final int MAX_DEPTH = 1024;

    private static final int MAJOR_UINT = 0;
    private static final int MAJOR_NEGINT = 1;
    private static final int MAJOR_BYTES = 2;
    private static final int MAJOR_TEXT = 3;
    private static final int MAJOR_ARRAY = 4;
    private static final int MAJOR_MAP = 5;
    private static final int MAJOR_TAG = 6;
    private static final int MAJOR_SIMPLE = 7;

    private static final int SIMPLE_FALSE = 0xf4;
    private static final int SIMPLE_TRUE = 0xf5;
    private static final int SIMPLE_NULL = 0xf6;
    private static final int SIMPLE_UNDEFINED = 0xf7;
    private static final int SIMPLE_F16 = 0xf9;
    private static final int SIMPLE_F32 = 0xfa;
    private static final int SIMPLE_F64 = 0xfb;

    private static final long TAG_DATETIME = 0L;
    private static final long TAG_EPOCH = 1L;
    private static final long TAG_SET = 258L;

    private static final int MAX_INITIAL_CAPACITY = 1024;

    private Cbor() {
    }

    public static byte[] encode(Object value) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(64);
        encode(value, out);
        return out.toByteArray();
    }

    public static void encode(Object value, ByteArrayOutputStream out) {
        writeValue(value, out, 0);
    }

    public static byte[] encodeError(TremulaClientException error) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(64);
        writeHead(out, MAJOR_MAP, 2);
        writeText(out, "code");
        writeText(out, error.getCode());
        writeText(out, "message");
        writeText(out, error.getDetail());
        return out.toByteArray();
    }

    public static Object decode(byte[] bytes) {
        return decode(bytes, 0, bytes.length);
    }

    public static Object decode(byte[] bytes, int offset, int length) {
        if (bytes == null) {
            throw new ProtocolException("CBOR payload is null");
        }
        Reader reader = new Reader(bytes, offset, length);
        Object value = reader.readValue(MAX_DEPTH);
        if (reader.remaining() != 0) {
            throw new ProtocolException("Trailing bytes after CBOR payload: " + reader.remaining());
        }
        return value;
    }

    @SuppressWarnings("unchecked")
    public static TremulaClientException decodeError(byte[] bytes) {
        Object val = decode(bytes);
        if (val instanceof Map<?, ?> rawMap) {
            Map<String, Object> map = (Map<String, Object>) rawMap;
            Object codeObj = map.get("code");
            Object msgObj = map.get("message");
            String code = codeObj instanceof String s ? s : "ERR";
            String msg = msgObj instanceof String s ? s : "Unknown error";
            return TremulaClientException.fromCode(code, msg);
        }
        return TremulaClientException.fromCode("ERR", String.valueOf(val));
    }

    static void writeArrayHeader(ByteArrayOutputStream out, int length) {
        writeHead(out, MAJOR_ARRAY, length);
    }

    static void writeText(ByteArrayOutputStream out, String text) {
        byte[] utf8 = text.getBytes(StandardCharsets.UTF_8);
        writeHead(out, MAJOR_TEXT, utf8.length);
        out.write(utf8, 0, utf8.length);
    }

    private static void writeValue(Object value, ByteArrayOutputStream out, int depth) {
        if (depth > MAX_DEPTH) {
            throw new ProtocolException("CBOR value is nested too deeply");
        }
        if (value == null) {
            out.write(SIMPLE_NULL);
        } else if (value instanceof Boolean b) {
            out.write(b ? SIMPLE_TRUE : SIMPLE_FALSE);
        } else if (value instanceof Long l) {
            writeInt64(out, l);
        } else if (value instanceof Integer i) {
            writeInt64(out, i.longValue());
        } else if (value instanceof Short s) {
            writeInt64(out, s.longValue());
        } else if (value instanceof Byte b) {
            writeInt64(out, b.longValue());
        } else if (value instanceof Double d) {
            writeFloat64(out, d);
        } else if (value instanceof Float f) {
            writeFloat64(out, f.doubleValue());
        } else if (value instanceof String s) {
            writeText(out, s);
        } else if (value instanceof byte[] bytes) {
            writeHead(out, MAJOR_BYTES, bytes.length);
            out.write(bytes, 0, bytes.length);
        } else if (value instanceof Instant instant) {
            writeHead(out, MAJOR_TAG, TAG_DATETIME);
            writeText(out, formatRfc3339Utc(instant));
        } else if (value instanceof List<?> list) {
            writeHead(out, MAJOR_ARRAY, list.size());
            for (Object item : list) {
                writeValue(item, out, depth + 1);
            }
        } else if (value instanceof Set<?> set) {
            writeHead(out, MAJOR_TAG, TAG_SET);
            writeHead(out, MAJOR_ARRAY, set.size());
            for (Object item : set) {
                writeValue(item, out, depth + 1);
            }
        } else if (value instanceof Map<?, ?> map) {
            writeHead(out, MAJOR_MAP, map.size());
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if (!(entry.getKey() instanceof String key)) {
                    throw new ProtocolException("CBOR map keys must be strings, got: "
                            + (entry.getKey() == null ? "null" : entry.getKey().getClass().getName()));
                }
                writeText(out, key);
                writeValue(entry.getValue(), out, depth + 1);
            }
        } else {
            throw new ProtocolException("Unsupported CBOR value type: " + value.getClass().getName());
        }
    }

    private static void writeInt64(ByteArrayOutputStream out, long v) {
        if (v >= 0) {
            writeHead(out, MAJOR_UINT, v);
        } else {
            writeHead(out, MAJOR_NEGINT, -1L - v);
        }
    }

    private static void writeFloat64(ByteArrayOutputStream out, double d) {
        long bits = Double.doubleToRawLongBits(d);
        out.write(SIMPLE_F64);
        out.write((int) (bits >>> 56));
        out.write((int) (bits >>> 48));
        out.write((int) (bits >>> 40));
        out.write((int) (bits >>> 32));
        out.write((int) (bits >>> 24));
        out.write((int) (bits >>> 16));
        out.write((int) (bits >>> 8));
        out.write((int) bits);
    }

    private static void writeHead(ByteArrayOutputStream out, int major, long value) {
        int prefix = major << 5;
        if (Long.compareUnsigned(value, 24L) < 0) {
            out.write(prefix | (int) value);
        } else if (Long.compareUnsigned(value, 0x100L) < 0) {
            out.write(prefix | 24);
            out.write((int) value);
        } else if (Long.compareUnsigned(value, 0x10000L) < 0) {
            out.write(prefix | 25);
            out.write((int) (value >>> 8));
            out.write((int) value);
        } else if (Long.compareUnsigned(value, 0x100000000L) < 0) {
            out.write(prefix | 26);
            out.write((int) (value >>> 24));
            out.write((int) (value >>> 16));
            out.write((int) (value >>> 8));
            out.write((int) value);
        } else {
            out.write(prefix | 27);
            out.write((int) (value >>> 56));
            out.write((int) (value >>> 48));
            out.write((int) (value >>> 40));
            out.write((int) (value >>> 32));
            out.write((int) (value >>> 24));
            out.write((int) (value >>> 16));
            out.write((int) (value >>> 8));
            out.write((int) value);
        }
    }

    private static String formatRfc3339Utc(Instant instant) {
        OffsetDateTime odt = instant.atOffset(ZoneOffset.UTC);
        int year = odt.getYear();
        if (year >= 0 && year <= 9999) {
            return String.format("%04d-%02d-%02dT%02d:%02d:%02d.%09dZ",
                    year,
                    odt.getMonthValue(),
                    odt.getDayOfMonth(),
                    odt.getHour(),
                    odt.getMinute(),
                    odt.getSecond(),
                    odt.getNano());
        }
        return DateTimeFormatter.ISO_INSTANT.format(instant);
    }

    private static final class Reader {
        private final byte[] buf;
        private final int end;
        private int pos;

        Reader(byte[] buf, int offset, int length) {
            if (offset < 0 || length < 0 || offset + length > buf.length) {
                throw new ProtocolException("Invalid CBOR slice bounds");
            }
            this.buf = buf;
            this.pos = offset;
            this.end = offset + length;
        }

        int remaining() {
            return end - pos;
        }

        private int readByte() {
            if (pos >= end) {
                throw new ProtocolException("Truncated CBOR payload");
            }
            return buf[pos++] & 0xff;
        }

        private long readArg(int ai) {
            if (ai < 24) {
                return ai;
            }
            if (ai == 24) {
                return readByte();
            }
            if (ai == 25) {
                requireBytes(2);
                long v = ((buf[pos] & 0xffL) << 8) | (buf[pos + 1] & 0xffL);
                pos += 2;
                return v;
            }
            if (ai == 26) {
                requireBytes(4);
                long v = ((buf[pos] & 0xffL) << 24)
                        | ((buf[pos + 1] & 0xffL) << 16)
                        | ((buf[pos + 2] & 0xffL) << 8)
                        | (buf[pos + 3] & 0xffL);
                pos += 4;
                return v;
            }
            if (ai == 27) {
                requireBytes(8);
                long v = ((buf[pos] & 0xffL) << 56)
                        | ((buf[pos + 1] & 0xffL) << 48)
                        | ((buf[pos + 2] & 0xffL) << 40)
                        | ((buf[pos + 3] & 0xffL) << 32)
                        | ((buf[pos + 4] & 0xffL) << 24)
                        | ((buf[pos + 5] & 0xffL) << 16)
                        | ((buf[pos + 6] & 0xffL) << 8)
                        | (buf[pos + 7] & 0xffL);
                pos += 8;
                return v;
            }
            if (ai == 31) {
                throw new ProtocolException("Indefinite-length CBOR items are not supported");
            }
            throw new ProtocolException("Invalid CBOR additional info: " + ai);
        }

        private long readInt64Arg(int ai) {
            long u = readArg(ai);
            if (Long.compareUnsigned(u, Long.MAX_VALUE) > 0) {
                throw new ProtocolException("CBOR integer exceeds int64 range");
            }
            return u;
        }

        private int readLength(int ai, int minItemBytes) {
            long len = readArg(ai);
            long maxAllowed = remaining() / Math.max(1, minItemBytes);
            if (Long.compareUnsigned(len, maxAllowed) > 0 || Long.compareUnsigned(len, Integer.MAX_VALUE) > 0) {
                throw new ProtocolException("Truncated CBOR payload");
            }
            return (int) len;
        }

        private void requireBytes(int count) {
            if (remaining() < count) {
                throw new ProtocolException("Truncated CBOR payload");
            }
        }

        private String readUtf8(int len) {
            requireBytes(len);
            CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT);
            try {
                String result = decoder.decode(ByteBuffer.wrap(buf, pos, len)).toString();
                pos += len;
                return result;
            } catch (CharacterCodingException e) {
                throw new ProtocolException("Invalid UTF-8 in CBOR text string", e);
            }
        }

        private String readTextString() {
            int initial = readByte();
            if ((initial >>> 5) != MAJOR_TEXT) {
                throw new ProtocolException("Expected CBOR text string");
            }
            int len = readLength(initial & 0x1f, 1);
            return readUtf8(len);
        }

        Object readValue(int depth) {
            int initial = readByte();
            int major = initial >>> 5;
            int ai = initial & 0x1f;

            return switch (major) {
                case MAJOR_UINT -> readInt64Arg(ai);
                case MAJOR_NEGINT -> -1L - readInt64Arg(ai);
                case MAJOR_BYTES -> {
                    int len = readLength(ai, 1);
                    byte[] out = new byte[len];
                    System.arraycopy(buf, pos, out, 0, len);
                    pos += len;
                    yield out;
                }
                case MAJOR_TEXT -> {
                    int len = readLength(ai, 1);
                    yield readUtf8(len);
                }
                case MAJOR_ARRAY -> {
                    if (depth <= 0) {
                        throw new ProtocolException("CBOR payload is nested too deeply");
                    }
                    int len = readLength(ai, 1);
                    List<Object> list = new ArrayList<>(Math.min(len, MAX_INITIAL_CAPACITY));
                    for (int i = 0; i < len; i++) {
                        list.add(readValue(depth - 1));
                    }
                    yield list;
                }
                case MAJOR_MAP -> {
                    if (depth <= 0) {
                        throw new ProtocolException("CBOR payload is nested too deeply");
                    }
                    int len = readLength(ai, 2);
                    Map<String, Object> map = new LinkedHashMap<>(Math.min(len, MAX_INITIAL_CAPACITY));
                    for (int i = 0; i < len; i++) {
                        String key = readTextString();
                        if (map.containsKey(key)) {
                            throw new ProtocolException("CBOR map has duplicate key: " + key);
                        }
                        map.put(key, readValue(depth - 1));
                    }
                    yield map;
                }
                case MAJOR_TAG -> readTagged(readArg(ai), depth);
                case MAJOR_SIMPLE -> readSimple(initial);
                default -> throw new ProtocolException("Unknown CBOR major type: " + major);
            };
        }

        private Object readTagged(long tag, int depth) {
            if (tag == TAG_DATETIME) {
                String text = readTextString();
                try {
                    return OffsetDateTime.parse(text, DateTimeFormatter.ISO_OFFSET_DATE_TIME).toInstant();
                } catch (DateTimeParseException e) {
                    throw new ProtocolException("Invalid RFC 3339 datetime: " + text, e);
                }
            }
            if (tag == TAG_EPOCH) {
                if (depth <= 0) {
                    throw new ProtocolException("CBOR payload is nested too deeply");
                }
                Object num = readValue(depth - 1);
                try {
                    if (num instanceof Long seconds) {
                        return Instant.ofEpochSecond(seconds);
                    }
                    if (num instanceof Double seconds) {
                        if (!Double.isFinite(seconds)) {
                            throw new ProtocolException("CBOR epoch time must be finite");
                        }
                        long wholeSeconds = (long) Math.floor(seconds);
                        long nanos = Math.round((seconds - wholeSeconds) * 1_000_000_000.0);
                        if (nanos >= 1_000_000_000L) {
                            wholeSeconds++;
                            nanos -= 1_000_000_000L;
                        }
                        return Instant.ofEpochSecond(wholeSeconds, nanos);
                    }
                    throw new ProtocolException("CBOR epoch tag requires a number");
                } catch (DateTimeException e) {
                    throw new ProtocolException("CBOR epoch time is out of range", e);
                }
            }
            if (tag == TAG_SET) {
                if (depth <= 0) {
                    throw new ProtocolException("CBOR payload is nested too deeply");
                }
                Object inner = readValue(depth - 1);
                if (!(inner instanceof List<?> list)) {
                    throw new ProtocolException("CBOR set tag (258) requires an array");
                }
                Set<Object> set = new LinkedHashSet<>(Math.min(list.size(), MAX_INITIAL_CAPACITY));
                set.addAll(list);
                return set;
            }
            throw new ProtocolException("Unsupported CBOR tag: " + Long.toUnsignedString(tag));
        }

        private Object readSimple(int initial) {
            return switch (initial) {
                case SIMPLE_FALSE -> Boolean.FALSE;
                case SIMPLE_TRUE -> Boolean.TRUE;
                case SIMPLE_NULL, SIMPLE_UNDEFINED -> null;
                case SIMPLE_F16 -> {
                    requireBytes(2);
                    int bits = ((buf[pos] & 0xff) << 8) | (buf[pos + 1] & 0xff);
                    pos += 2;
                    yield decodeHalf(bits);
                }
                case SIMPLE_F32 -> {
                    requireBytes(4);
                    int bits = ((buf[pos] & 0xff) << 24)
                            | ((buf[pos + 1] & 0xff) << 16)
                            | ((buf[pos + 2] & 0xff) << 8)
                            | (buf[pos + 3] & 0xff);
                    pos += 4;
                    yield (double) Float.intBitsToFloat(bits);
                }
                case SIMPLE_F64 -> {
                    requireBytes(8);
                    long bits = ((buf[pos] & 0xffL) << 56)
                            | ((buf[pos + 1] & 0xffL) << 48)
                            | ((buf[pos + 2] & 0xffL) << 40)
                            | ((buf[pos + 3] & 0xffL) << 32)
                            | ((buf[pos + 4] & 0xffL) << 24)
                            | ((buf[pos + 5] & 0xffL) << 16)
                            | ((buf[pos + 6] & 0xffL) << 8)
                            | (buf[pos + 7] & 0xffL);
                    pos += 8;
                    yield Double.longBitsToDouble(bits);
                }
                default -> throw new ProtocolException("Unsupported CBOR simple value: 0x" + Integer.toHexString(initial));
            };
        }

        private static double decodeHalf(int bits) {
            int sign = (bits >>> 15) & 1;
            int exp = (bits >>> 10) & 0x1f;
            int mant = bits & 0x3ff;
            double val;
            if (exp == 0) {
                val = Math.scalb((double) mant, -24);
            } else if (exp == 31) {
                val = (mant == 0) ? Double.POSITIVE_INFINITY : Double.NaN;
            } else {
                val = Math.scalb((double) (mant + 1024), exp - 25);
            }
            return sign == 1 ? -val : val;
        }
    }
}
