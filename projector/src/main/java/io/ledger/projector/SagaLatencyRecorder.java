package io.ledger.projector;

import io.ledger.common.event.LedgerEvent;
import io.ledger.common.event.TransferCredited;
import io.ledger.common.event.TransferDebitRejected;
import io.ledger.common.event.TransferRefunded;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

/**
 * Latência da saga: do POST /transfers (api.transfer_requests.created_at) até o evento terminal.
 * Roda fora da transação da projeção: se a tabela da api não existir, só não mede.
 */
@Component
class SagaLatencyRecorder {
    private static final Logger log = LoggerFactory.getLogger(SagaLatencyRecorder.class);
    private final JdbcClient jdbc;
    private final MeterRegistry meters;

    SagaLatencyRecorder(JdbcClient jdbc, MeterRegistry meters) {
        this.jdbc = jdbc;
        this.meters = meters;
    }

    void record(LedgerEvent event) {
        String outcome = switch (event) {
            case TransferCredited e -> TransferStatus.COMPLETED.name();
            case TransferRefunded e -> TransferStatus.FAILED.name();
            case TransferDebitRejected e -> TransferStatus.REJECTED.name();
            default -> null;
        };
        if (outcome == null) {
            return;
        }
        UUID transferId = ((LedgerEvent.TransferEvent) event).transferId();
        try {
            jdbc.sql("select created_at from api.transfer_requests where id = ?").param(transferId)
                    .query(Timestamp.class).optional()
                    .ifPresent(requested -> Timer.builder("ledger.saga")
                            .description("Tempo do POST /transfers até o estado final")
                            .tag("outcome", outcome)
                            .publishPercentileHistogram()
                            .maximumExpectedValue(Duration.ofSeconds(120))
                            .register(meters)
                            .record(Duration.between(requested.toInstant(), Instant.now())));
        } catch (DataAccessException e) {
            log.debug("Latência da saga não medida: {}", e.getMessage());
        }
    }
}
