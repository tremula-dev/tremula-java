package dev.tremula;

/**
 * Thrown when the server refuses a write because memory usage exceeds {@code maxmemory} ({@code OOM}).
 */
public class OutOfMemoryException extends TremulaClientException {
    private static final long serialVersionUID = 1L;

    public OutOfMemoryException(String detail) {
        super("OOM", detail);
    }
}
