package io.ledger.projector;

import io.ledger.common.Entry;
import io.ledger.common.event.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.util.Comparator;
import java.util.UUID;

/** Projeta eventos no read model. Idempotente por eventId; status de transferência nunca regride. */
@Service
public class EventProjector {
    private final JdbcClient jdbc;

    public EventProjector(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** @return false se o evento já tinha sido projetado (duplicado) */
    @Transactional
    public boolean apply(LedgerEvent event) {
        int inserted = jdbc.sql("insert into readmodel.processed_events (event_id) values (?) on conflict do nothing")
                .param(event.eventId()).update();
        if (inserted == 0) {
            return false;
        }
        if (event instanceof AccountOpened e) {
            jdbc.sql("""
                    insert into readmodel.accounts (id, status, balance) values (?, 'OPEN', 0)
                    on conflict (id) do update set status = 'OPEN', updated_at = now()""")
                    .param(e.accountId()).update();
        }
        UUID transferId = event instanceof LedgerEvent.TransferEvent t ? t.transferId() : null;
        // Ordem fixa por conta evita deadlock entre projeções concorrentes que tocam as mesmas linhas.
        event.entries().stream().sorted(Comparator.comparing(Entry::accountId)).forEach(entry -> {
            jdbc.sql("""
                    insert into readmodel.entries (event_id, transfer_id, account_id, amount, created_at)
                    values (?, ?, ?, ?, ?)""")
                    .params(event.eventId(), transferId, entry.accountId(), entry.amount(),
                            Timestamp.from(event.occurredAt()))
                    .update();
            jdbc.sql("""
                    insert into readmodel.accounts (id, status, balance) values (?, 'OPEN', ?)
                    on conflict (id) do update set balance = accounts.balance + excluded.balance, updated_at = now()""")
                    .params(entry.accountId(), entry.amount()).update();
        });
        switch (event) {
            case TransferDebited e -> upsertTransfer(e, TransferStatus.PENDING, null);
            case TransferDebitRejected e -> upsertTransfer(e, TransferStatus.REJECTED, e.reason());
            case TransferCredited e -> upsertTransfer(e, TransferStatus.COMPLETED, null);
            case TransferCreditRejected e -> upsertTransfer(e, TransferStatus.PENDING, e.reason());
            case TransferRefunded e -> upsertTransfer(e, TransferStatus.FAILED, e.reason());
            default -> {
            }
        }
        return true;
    }

    private void upsertTransfer(LedgerEvent.TransferEvent e, TransferStatus status, String reason) {
        jdbc.sql("""
                insert into readmodel.transfers (id, source, destination, amount, status, reason, created_at)
                values (?, ?, ?, ?, ?, ?, ?)
                on conflict (id) do update set
                    status = case when transfers.status = 'PENDING' then excluded.status else transfers.status end,
                    reason = coalesce(excluded.reason, transfers.reason),
                    updated_at = now()""")
                .params(e.transferId(), e.source(), e.destination(), e.amount(), status.name(), reason,
                        Timestamp.from(e.occurredAt()))
                .update();
    }
}
