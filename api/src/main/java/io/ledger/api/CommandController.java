package io.ledger.api;

import com.fasterxml.jackson.core.JsonProcessingException;
import io.ledger.api.dto.AcceptedResponse;
import io.ledger.api.dto.DepositRequest;
import io.ledger.api.dto.TransferRequest;
import io.ledger.common.Ids;
import io.ledger.common.LedgerJson;
import io.ledger.common.Limits;
import io.ledger.common.command.DebitForTransfer;
import io.ledger.common.command.Deposit;
import io.ledger.common.command.OpenAccount;
import io.swagger.v3.oas.annotations.Operation;
import jakarta.validation.Valid;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.*;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.UUID;
import java.util.function.Supplier;

/** Comandos (escrita). Todos são assíncronos: respondem 202 e o resultado aparece nas consultas. */
@RestController
public class CommandController {
    private final IdempotencyService idempotency;
    private final CommandPublisher publisher;
    private final JdbcClient jdbc;

    public CommandController(IdempotencyService idempotency, CommandPublisher publisher, JdbcClient jdbc) {
        this.idempotency = idempotency;
        this.publisher = publisher;
        this.jdbc = jdbc;
    }

    /** Id do recurso criado pela operação: determinístico a partir da Idempotency-Key. */
    static UUID resourceId(String key, String operation) {
        return Ids.derive(key, operation);
    }

    /** Id do comando publicado: o mesmo em qualquer reenvio, para o processor deduplicar. */
    static UUID commandId(String key, String operation) {
        return Ids.derive(key, operation, "command");
    }

    @Operation(summary = "Abre uma conta")
    @PostMapping("/accounts")
    ResponseEntity<String> openAccount(@RequestHeader("Idempotency-Key") String key) {
        return run(key, "POST /accounts", "", () -> {
            UUID accountId = resourceId(key, "account");
            publisher.publish(new OpenAccount(commandId(key, "account"), accountId.toString()));
            return accepted(accountId);
        });
    }

    @Operation(summary = "Deposita na conta (dinheiro entrando no sistema)")
    @PostMapping("/accounts/{accountId}/deposits")
    ResponseEntity<String> deposit(@RequestHeader("Idempotency-Key") String key, @PathVariable String accountId,
                                   @Valid @RequestBody DepositRequest req) {
        requireValidAmount(req.amount());
        return run(key, "POST /accounts/" + accountId + "/deposits", json(req), () -> {
            UUID depositId = resourceId(key, "deposit");
            publisher.publish(new Deposit(commandId(key, "deposit"), depositId, accountId, req.amount()));
            return accepted(depositId);
        });
    }

    @Operation(summary = "Transfere entre contas (saga assíncrona)")
    @PostMapping("/transfers")
    ResponseEntity<String> transfer(@RequestHeader("Idempotency-Key") String key,
                                    @Valid @RequestBody TransferRequest req) {
        requireValidAmount(req.amount());
        if (req.source().equals(req.destination())) {
            throw new ApiExceptions.InvalidRequest("source e destination devem ser contas diferentes");
        }
        return run(key, "POST /transfers", json(req), () -> {
            UUID transferId = resourceId(key, "transfer");
            jdbc.sql("insert into api.transfer_requests (id, source, destination, amount) values (?, ?, ?, ?) on conflict do nothing")
                    .params(transferId, req.source(), req.destination(), req.amount()).update();
            publisher.publish(new DebitForTransfer(commandId(key, "transfer"), transferId, req.source(),
                    req.destination(), req.amount()));
            return accepted(transferId);
        });
    }

    private ResponseEntity<String> run(String key, String route, String body, Supplier<StoredResponse> action) {
        if (key.isBlank()) {
            throw new ApiExceptions.InvalidRequest("Idempotency-Key não pode ser vazia");
        }
        StoredResponse r = idempotency.execute(key, sha256(route + "\n" + body), action);
        return ResponseEntity.status(r.status()).contentType(MediaType.APPLICATION_JSON).body(r.body());
    }

    private static void requireValidAmount(long amount) {
        if (!Limits.isValidAmount(amount)) {
            throw new ApiExceptions.InvalidRequest(
                    "amount deve estar entre 1 e " + Limits.MAX_AMOUNT + " centavos");
        }
    }

    private static StoredResponse accepted(UUID id) {
        return new StoredResponse(202, json(AcceptedResponse.pending(id)));
    }

    private static String json(Object value) {
        try {
            return LedgerJson.mapper().writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    static String sha256(String s) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(s.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
