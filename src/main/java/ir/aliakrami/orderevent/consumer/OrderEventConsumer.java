package ir.aliakrami.orderevent.consumer;

import ir.aliakrami.orderevent.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

/**
 * Consumes OrderEvent messages from Kafka topics.
 *
 * <p>Both topics share the same consumer group so this service receives
 * all order lifecycle events. In a real system you would dispatch to
 * separate handlers (e.g. inventory, notifications) from here.</p>
 */
@Slf4j
@Service
public class OrderEventConsumer {

    @KafkaListener(
            topics = {"${kafka.topics.order-created}", "${kafka.topics.order-cancelled}"},
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(
            ConsumerRecord<String, OrderEvent> record,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {

        OrderEvent event = record.value();

        log.info("Received event [{}] type [{}] from topic [{}] partition [{}] offset [{}]",
                event.getEventId(),
                event.getEventType(),
                topic,
                partition,
                offset);

        switch (event.getEventType()) {
            case ORDER_CREATED   -> handleOrderCreated(event);
            case ORDER_CANCELLED -> handleOrderCancelled(event);
            default              -> log.warn("Unknown event type: {}", event.getEventType());
        }
    }

    private void handleOrderCreated(OrderEvent event) {
        // TODO: integrate with inventory, notification, or billing service
        log.debug("Processing ORDER_CREATED for orderId [{}] customerId [{}] amount [{} {}]",
                event.getOrderId(),
                event.getCustomerId(),
                event.getTotalAmount(),
                event.getCurrency());
    }

    private void handleOrderCancelled(OrderEvent event) {
        // TODO: trigger refund, release inventory, send cancellation email
        log.debug("Processing ORDER_CANCELLED for orderId [{}]", event.getOrderId());
    }
}
