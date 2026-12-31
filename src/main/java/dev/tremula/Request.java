package dev.tremula;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable Tremula command request.
 *
 * <p>Encoded on the wire as a CBOR array {@code [op, path?, value?, opts?]} with trailing nulls omitted.
 * {@code path} may be either a text path ({@link String}) or binary path bytes ({@code "PI"} plan or 6-byte {@code "PH"} handle).
 */
public final class Request {
    private final String op;
    private final String path;
    private final byte[] planBytes;
    private final Object value;
    private final Map<String, Object> opts;

    public Request(String op, String path, Object value, Map<String, Object> opts) {
        this(op, path, null, value, opts);
    }

    private Request(String op, String path, byte[] planBytes, Object value, Map<String, Object> opts) {
        this.op = Objects.requireNonNull(op, "op");
        if (path != null && planBytes != null) {
            throw new IllegalArgumentException("Request cannot specify both text path and binary planBytes");
        }
        this.path = path;
        this.planBytes = planBytes != null ? Arrays.copyOf(planBytes, planBytes.length) : null;
        this.value = value;
        this.opts = (opts == null || opts.isEmpty()) ? null : Collections.unmodifiableMap(new LinkedHashMap<>(opts));
    }

    public static Request of(String op) {
        return new Request(op, null, null, null, null);
    }

    public static Request of(String op, String path) {
        return new Request(op, path, null, null, null);
    }

    public static Request of(String op, String path, Object value) {
        return new Request(op, path, null, value, null);
    }

    public static Request of(String op, String path, Object value, Map<String, Object> opts) {
        return new Request(op, path, null, value, opts);
    }

    public static Request ofPlan(String op, byte[] planBytes, Object value, Map<String, Object> opts) {
        return new Request(op, null, Objects.requireNonNull(planBytes, "planBytes"), value, opts);
    }

    public String getOp() {
        return op;
    }

    public String getPath() {
        return path;
    }

    public byte[] getPlanBytes() {
        return planBytes != null ? Arrays.copyOf(planBytes, planBytes.length) : null;
    }

    public Object getValue() {
        return value;
    }

    public Map<String, Object> getOpts() {
        return opts;
    }

    public boolean hasPath() {
        return path != null || planBytes != null;
    }

    /**
     * Number of array elements remaining once trailing nulls are dropped.
     */
    public int arity() {
        if (opts != null) {
            return 4;
        }
        if (value != null) {
            return 3;
        }
        return hasPath() ? 2 : 1;
    }

    /**
     * Returns a copy of this request with the supplied options map replacing the existing options.
     */
    public Request withOpts(Map<String, Object> newOpts) {
        return new Request(op, path, planBytes, value, newOpts);
    }

    /**
     * Returns the positional envelope as a plain {@link List} suitable for nesting inside a {@code batch} command.
     */
    public List<Object> toCborList() {
        int n = arity();
        List<Object> list = new ArrayList<>(n);
        list.add(op);
        if (n > 1) {
            list.add(planBytes != null ? getPlanBytes() : path);
        }
        if (n > 2) {
            list.add(value);
        }
        if (n > 3) {
            list.add(opts);
        }
        return list;
    }

    public byte[] encode() {
        ByteArrayOutputStream out = new ByteArrayOutputStream(64);
        encode(out);
        return out.toByteArray();
    }

    public void encode(ByteArrayOutputStream out) {
        int n = arity();
        Cbor.writeArrayHeader(out, n);
        Cbor.writeText(out, op);
        if (n > 1) {
            Cbor.encode(planBytes != null ? planBytes : path, out);
        }
        if (n > 2) {
            Cbor.encode(value, out);
        }
        if (n > 3) {
            Cbor.encode(opts, out);
        }
    }
}
