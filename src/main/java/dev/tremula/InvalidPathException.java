package dev.tremula;

/**
 * Thrown when a path expression is malformed or disallowed for an operation ({@code INVALIDPATH}).
 */
public class InvalidPathException extends TremulaClientException {
    private static final long serialVersionUID = 1L;

    public InvalidPathException(String detail) {
        super("INVALIDPATH", detail);
    }
}
