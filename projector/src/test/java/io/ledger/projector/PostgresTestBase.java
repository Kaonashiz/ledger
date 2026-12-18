package io.ledger.projector;

import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.containers.PostgreSQLContainer;

@SpringBootTest
@ActiveProfiles("test")
abstract class PostgresTestBase {
    /** Um contêiner para todas as classes de teste (o contexto Spring é reaproveitado entre elas). */
    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    static {
        POSTGRES.start();
    }

    @Autowired
    protected JdbcClient jdbc;

    @BeforeEach
    void cleanReadModel() {
        jdbc.sql("truncate readmodel.processed_events, readmodel.entries, readmodel.transfers").update();
        jdbc.sql("delete from readmodel.accounts where id not in ('EXTERNAL','TRANSIT')").update();
        jdbc.sql("update readmodel.accounts set balance = 0").update();
    }

    protected long balance(String id) {
        return jdbc.sql("select balance from readmodel.accounts where id = ?").param(id).query(Long.class).single();
    }

    protected String transferStatus(Object id) {
        return jdbc.sql("select status from readmodel.transfers where id = ?").param(id).query(String.class).single();
    }
}
