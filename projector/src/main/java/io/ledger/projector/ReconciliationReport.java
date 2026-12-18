package io.ledger.projector;

import java.time.Instant;
import java.util.List;

public record ReconciliationReport(boolean ok, List<String> problems, Instant checkedAt) {
}
