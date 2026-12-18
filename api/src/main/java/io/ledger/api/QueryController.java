package io.ledger.api;

import io.ledger.api.dto.AccountView;
import io.ledger.api.dto.EntryView;
import io.ledger.api.dto.StatementPage;
import io.ledger.api.dto.TransferView;
import io.swagger.v3.oas.annotations.Operation;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;
import java.util.UUID;

/** Consultas (leitura) sobre o read model. Eventualmente consistentes com os comandos. */
@RestController
class QueryController {
    static final int MAX_PAGE = 200;
    private final JdbcClient jdbc;

    QueryController(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Operation(summary = "Saldo e status da conta")
    @GetMapping("/accounts/{id}")
    AccountView account(@PathVariable String id) {
        return jdbc.sql("select id, status, balance from readmodel.accounts where id = ?").param(id)
                .query(AccountView.class).optional()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "conta não encontrada"));
    }

    @Operation(summary = "Extrato paginado (mais recentes primeiro)")
    @GetMapping("/accounts/{id}/statement")
    StatementPage statement(@PathVariable String id, @RequestParam(required = false) Long cursor,
                            @RequestParam(defaultValue = "50") int limit) {
        if (limit < 1 || limit > MAX_PAGE) {
            throw new ApiExceptions.InvalidRequest("limit deve estar entre 1 e " + MAX_PAGE);
        }
        account(id);
        List<EntryView> rows = jdbc.sql("""
                        select id, event_id, transfer_id, amount, created_at from readmodel.entries
                        where account_id = ? and id < ? order by id desc limit ?""")
                .params(id, cursor == null ? Long.MAX_VALUE : cursor, limit + 1)
                .query((rs, i) -> new EntryView(rs.getLong(1), rs.getObject(2, UUID.class),
                        rs.getObject(3, UUID.class), rs.getLong(4), rs.getTimestamp(5).toInstant()))
                .list();
        boolean more = rows.size() > limit;
        List<EntryView> items = more ? rows.subList(0, limit) : rows;
        return new StatementPage(items, more ? String.valueOf(items.getLast().id()) : null);
    }

    @Operation(summary = "Status da transferência: PENDING, COMPLETED, REJECTED ou FAILED")
    @GetMapping("/transfers/{id}")
    TransferView transfer(@PathVariable UUID id) {
        return jdbc.sql("""
                        select id, source, destination, amount, status, reason from readmodel.transfers where id = ?
                        union all
                        select id, source, destination, amount, 'PENDING', null from api.transfer_requests r
                        where id = ? and not exists (select 1 from readmodel.transfers t where t.id = r.id)""")
                .params(id, id)
                .query(TransferView.class).optional()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "transferência não encontrada"));
    }
}
