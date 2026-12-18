package io.ledger.processor;

import io.ledger.common.command.Command;
import io.ledger.common.event.LedgerEvent;

import java.util.List;

/**
 * Resultado de decidir um comando.
 *
 * @param newState  novo estado da conta, ou {@code null} se o estado não muda
 * @param events    eventos a publicar em ledger.events
 * @param followUps comandos de continuação da saga, publicados em ledger.commands
 */
public record Decision(AccountState newState, List<LedgerEvent> events, List<Command> followUps) {

    static Decision of(AccountState newState, LedgerEvent event) {
        return new Decision(newState, List.of(event), List.of());
    }

    static Decision noop() {
        return new Decision(null, List.of(), List.of());
    }
}
