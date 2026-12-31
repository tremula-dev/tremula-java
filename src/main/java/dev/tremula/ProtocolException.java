package dev.tremula;

/**
 * Thrown when the wire byte stream violates framing or restricted CBOR profile rules.
 */
public class ProtocolException extends TremulaException {
    private static final long serialVersionUID = 1L;

    public ProtocolException(String message) {
        super(message);
    }

    public ProtocolException(String message, Throwable cause) {
        super(message, cause);
    }
}
