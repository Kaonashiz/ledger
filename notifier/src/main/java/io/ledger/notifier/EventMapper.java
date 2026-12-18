package io.ledger.notifier;

import io.ledger.common.event.*;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/** Traduz eventos internos em eventos públicos. Eventos intermediários da saga não são publicados. */
public final class EventMapper {
    private EventMapper() {
    }

    public static Optional<PublicEvent> map(LedgerEvent event) {
        return switch (event) {
            case Deposited e -> Optional.of(new PublicEvent(e.eventId(), "deposit.completed", e.occurredAt(),
                    Map.of("depositId", e.depositId(), "accountId", e.accountId(), "amount", e.amount())));
            case TransferCredited e -> Optional.of(transfer(e, "transfer.completed", null));
            case TransferDebitRejected e -> Optional.of(transfer(e, "transfer.rejected", e.reason()));
            case TransferRefunded e -> Optional.of(transfer(e, "transfer.failed", e.reason()));
            default -> Optional.empty();
        };
    }

    private static PublicEvent transfer(LedgerEvent.TransferEvent e, String type, String reason) {
        var data = new LinkedHashMap<String, Object>();
        data.put("transferId", e.transferId());
        data.put("source", e.source());
        data.put("destination", e.destination());
        data.put("amount", e.amount());
        if (reason != null) {
            data.put("reason", reason);
        }
        return new PublicEvent(e.eventId(), type, e.occurredAt(), data);
    }
}
