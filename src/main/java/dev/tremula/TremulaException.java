package dev.tremula;

/**
 * Base runtime exception for all Tremula client errors.
 */
public class TremulaException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public TremulaException(String message) {
        super(message);
    }

    public TremulaException(String message, Throwable cause) {
        super(message, cause);
    }
}
