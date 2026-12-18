package io.ledger.projector;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Confere as invariantes do razão:
 * 1. a soma de todos os lançamentos é zero;
 * 2. o saldo de cada conta é a soma dos seus lançamentos;
 * 3. transferências terminais não deixam dinheiro em TRANSIT (ignora as alteradas há menos que o "grace").
 * Juntas, (2) e (3) garantem que o saldo de TRANSIT é exatamente o das transferências em andamento.
 */
@Service
public class ReconciliationService {
    private static final Logger log = LoggerFactory.getLogger(ReconciliationService.class);

    private final JdbcClient jdbc;
    private final Duration grace;
    private final AtomicReference<ReconciliationReport> last = new AtomicReference<>();

    public ReconciliationService(JdbcClient jdbc, MeterRegistry meters,
                                 @Value("${ledger.reconciliation.grace:30s}") Duration grace) {
        this.jdbc = jdbc;
        this.grace = grace;
        Gauge.builder("ledger_reconciliation_ok", last, r -> r.get() == null ? 1 : (r.get().ok() ? 1 : 0))
                .description("1 se a última reconciliação bateu, 0 se encontrou divergência")
                .register(meters);
    }

    @Transactional(readOnly = true, isolation = org.springframework.transaction.annotation.Isolation.REPEATABLE_READ)
    public ReconciliationReport run() {
        List<String> problems = new ArrayList<>();

        long total = jdbc.sql("select coalesce(sum(amount), 0) from readmodel.entries").query(Long.class).single();
        if (total != 0) {
            problems.add("soma global dos lançamentos = " + total + " (esperado 0)");
        }

        jdbc.sql("""
                select a.id, a.balance, coalesce(sum(e.amount), 0) as entries
                from readmodel.accounts a left join readmodel.entries e on e.account_id = a.id
                group by a.id, a.balance
                having a.balance <> coalesce(sum(e.amount), 0)""")
                .query((rs, i) -> "conta %s: saldo %d ≠ soma dos lançamentos %d"
                        .formatted(rs.getString(1), rs.getLong(2), rs.getLong(3)))
                .list().forEach(problems::add);

        jdbc.sql("""
                select t.id, coalesce(sum(e.amount), 0) as in_transit
                from readmodel.transfers t
                left join readmodel.entries e on e.transfer_id = t.id and e.account_id = 'TRANSIT'
                where t.status <> 'PENDING' and t.updated_at < now() - make_interval(secs => ?)
                group by t.id
                having coalesce(sum(e.amount), 0) <> 0""")
                .param(grace.toSeconds())
                .query((rs, i) -> "transferência %s terminal com %d ainda em TRANSIT"
                        .formatted(rs.getString(1), rs.getLong(2)))
                .list().forEach(problems::add);

        var report = new ReconciliationReport(problems.isEmpty(), List.copyOf(problems), Instant.now());
        last.set(report);
        if (!report.ok()) {
            log.error("RECONCILIAÇÃO FALHOU: {}", problems);
        }
        return report;
    }

    public ReconciliationReport lastReport() {
        var r = last.get();
        return r != null ? r : run();
    }
}
