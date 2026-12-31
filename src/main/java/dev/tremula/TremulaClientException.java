package dev.tremula;

import java.util.Objects;

/**
 * Server-returned command error carrying a protocol error {@code code} and human-readable {@code detail}.
 */
public class TremulaClientException extends TremulaException {
    private static final long serialVersionUID = 1L;

    private final String code;
    private final String detail;

    public TremulaClientException(String code, String detail) {
        super(code + " " + detail);
        this.code = Objects.requireNonNull(code, "code");
        this.detail = Objects.requireNonNull(detail, "detail");
    }

    public String getCode() {
        return code;
    }

    public String getDetail() {
        return detail;
    }

    /**
     * Instantiates the most specific {@link TremulaClientException} subclass for the given error code.
     */
    public static TremulaClientException fromCode(String code, String detail) {
        String safeCode = code != null ? code : "ERR";
        String safeDetail = detail != null ? detail : "Unknown error";
        return switch (safeCode) {
            case "WRONGTYPE" -> new WrongTypeException(safeDetail);
            case "INVALIDPATH" -> new InvalidPathException(safeDetail);
            case "OOM" -> new OutOfMemoryException(safeDetail);
            default -> new TremulaClientException(safeCode, safeDetail);
        };
    }
}
