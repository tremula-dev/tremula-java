package dev.tremula;

/**
 * Thrown when an operation targets a path whose stored value has an incompatible type ({@code WRONGTYPE}).
 */
public class WrongTypeException extends TremulaClientException {
    private static final long serialVersionUID = 1L;

    public WrongTypeException(String detail) {
        super("WRONGTYPE", detail);
    }
}
