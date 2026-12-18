package io.ledger.api.dto;

import java.util.List;

public record StatementPage(List<EntryView> items, String nextCursor) {
}
