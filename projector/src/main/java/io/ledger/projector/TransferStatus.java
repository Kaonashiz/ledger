package io.ledger.projector;

public enum TransferStatus {
    PENDING, COMPLETED, REJECTED, FAILED;

    public boolean isTerminal() {
        return this != PENDING;
    }
}
