package dev.tremula;

/**
 * Thrown when a request could not be sent because the connection was already closed,
 * guaranteeing it had no effect on the server.
 */
public class NotSentException extends TremulaException {
    private static final long serialVersionUID = 1L;

    public NotSentException(String message) {
        super(message);
    }

    public NotSentException(String message, Throwable cause) {
        super(message, cause);
    }
}
