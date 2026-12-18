package io.ledger.notifier;

import io.ledger.common.Topics;
import io.ledger.common.event.LedgerEvent;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
class NotifierListener {
    private final SubscriptionRepository subscriptions;
    private final WebhookSender sender;
    private final MeterRegistry meters;

    NotifierListener(SubscriptionRepository subscriptions, WebhookSender sender, MeterRegistry meters) {
        this.subscriptions = subscriptions;
        this.sender = sender;
        this.meters = meters;
    }

    @KafkaListener(topics = Topics.EVENTS, groupId = "notifier")
    void on(LedgerEvent event) {
        if (event == null) {
            return;
        }
        EventMapper.map(event).ifPresent(pub -> {
            for (Subscription sub : subscriptions.findByEventType(pub.type())) {
                boolean ok = sender.deliver(sub, pub);
                meters.counter("ledger_webhook_deliveries_total", "type", pub.type(),
                        "result", ok ? "delivered" : "dead_letter").increment();
            }
        });
    }
}
