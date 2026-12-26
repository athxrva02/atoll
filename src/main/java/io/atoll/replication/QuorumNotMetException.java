package io.atoll.replication;

/** Raised when fewer than the required W acks / R responses can be collected (spec §5). */
public class QuorumNotMetException extends RuntimeException {

    private final int required;
    private final int available;
    private final String detail;

    public QuorumNotMetException(int required, int available, String detail) {
        super("quorum not met: required " + required + ", available " + available + " (" + detail + ")");
        this.required = required;
        this.available = available;
        this.detail = detail;
    }

    public int required() {
        return required;
    }

    public int available() {
        return available;
    }

    public String detail() {
        return detail;
    }
}
