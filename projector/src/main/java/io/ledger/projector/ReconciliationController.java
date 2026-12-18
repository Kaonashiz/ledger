package io.ledger.projector;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
class ReconciliationController {
    private final ReconciliationService service;

    ReconciliationController(ReconciliationService service) {
        this.service = service;
    }

    @GetMapping("/reconciliation")
    ReconciliationReport get(@RequestParam(defaultValue = "false") boolean now) {
        return now ? service.run() : service.lastReport();
    }
}
