package io.ledger.projector;

import io.ledger.common.Entry;
import io.ledger.common.event.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.util.*;

/**
 * Projeta eventos no read model, em lote: uma transação por lote, com as variações de saldo somadas por conta.
 * Assim a linha da conta TRANSIT (tocada por toda transferência) é atualizada uma vez por lote, não por evento.
 * Idempotente por eventId; o status de transferência nunca regride; linhas são travadas sempre na mesma ordem
 * (contas por id, depois transferências por id), o que evita deadlock entre consumidores concorrentes.
 */
@Service
public class EventProjector {
    private final JdbcClient jdbc;
    private final JdbcTemplate template;

    public EventProjector(JdbcClient jdbc, JdbcTemplate template) {
        this.jdbc = jdbc;
        this.template = template;
    }

    /** @return false se o evento já tinha sido projetado (duplicado) */
    @Transactional
    public boolean apply(LedgerEvent event) {
        return !applyBatch(List.of(event)).isEmpty();
    }

    /** @return os eventos efetivamente aplicados (sem os já projetados antes ou repetidos no lote) */
    @Transactional
    public List<LedgerEvent> applyBatch(List<? extends LedgerEvent> batch) {
        Map<UUID, LedgerEvent> unique = new LinkedHashMap<>();
        batch.forEach(e -> unique.putIfAbsent(e.eventId(), e));
        Set<UUID> fresh = new HashSet<>(jdbc.sql("""
                        insert into readmodel.processed_events (event_id)
                        select unnest(?::uuid[]) on conflict do nothing returning event_id""")
                .param(unique.keySet().toArray(UUID[]::new))
                .query(UUID.class).list());
        List<LedgerEvent> events = unique.values().stream().filter(e -> fresh.contains(e.eventId())).toList();
        if (events.isEmpty()) {
            return events;
        }

        Map<String, Long> deltas = new TreeMap<>();
        events.stream().filter(AccountOpened.class::isInstance).forEach(e -> deltas.putIfAbsent(e.accountId(), 0L));
        List<Object[]> entryRows = new ArrayList<>();
        for (LedgerEvent e : events) {
            UUID transferId = e instanceof LedgerEvent.TransferEvent t ? t.transferId() : null;
            for (Entry entry : e.entries()) {
                entryRows.add(new Object[]{e.eventId(), transferId, entry.accountId(), entry.amount(),
                        Timestamp.from(e.occurredAt())});
                deltas.merge(entry.accountId(), entry.amount(), Long::sum);
            }
        }
        template.batchUpdate("""
                insert into readmodel.entries (event_id, transfer_id, account_id, amount, created_at)
                values (?, ?, ?, ?, ?)""", entryRows);
        template.batchUpdate("""
                insert into readmodel.accounts (id, status, balance) values (?, 'OPEN', ?)
                on conflict (id) do update set balance = accounts.balance + excluded.balance, updated_at = now()""",
                deltas.entrySet().stream().map(d -> new Object[]{d.getKey(), d.getValue()}).toList());

        List<Object[]> transferRows = events.stream()
                .filter(LedgerEvent.TransferEvent.class::isInstance)
                .map(e -> (LedgerEvent.TransferEvent) e)
                .sorted(Comparator.comparing(LedgerEvent.TransferEvent::transferId))
                .map(EventProjector::transferRow)
                .toList();
        template.batchUpdate("""
                insert into readmodel.transfers (id, source, destination, amount, status, reason, created_at)
                values (?, ?, ?, ?, ?, ?, ?)
                on conflict (id) do update set
                    status = case when transfers.status = 'PENDING' then excluded.status else transfers.status end,
                    reason = coalesce(excluded.reason, transfers.reason),
                    updated_at = now()""", transferRows);
        return events;
    }

    private static Object[] transferRow(LedgerEvent.TransferEvent e) {
        TransferStatus status;
        String reason = null;
        switch (e) {
            case TransferDebited d -> status = TransferStatus.PENDING;
            case TransferDebitRejected d -> {
                status = TransferStatus.REJECTED;
                reason = d.reason();
            }
            case TransferCredited d -> status = TransferStatus.COMPLETED;
            case TransferCreditRejected d -> {
                status = TransferStatus.PENDING;
                reason = d.reason();
            }
            case TransferRefunded d -> {
                status = TransferStatus.FAILED;
                reason = d.reason();
            }
        }
        return new Object[]{e.transferId(), e.source(), e.destination(), e.amount(), status.name(), reason,
                Timestamp.from(e.occurredAt())};
    }
}
