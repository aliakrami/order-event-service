package ir.aliakrami.orderevent.producer;

import ir.aliakrami.orderevent.model.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

/**
 * Publishes OrderEvent messages to the appropriate Kafka topic.
 *
 * <p>Uses the event's orderId as the message key so that all events
 * for the same order are guaranteed to land on the same partition,
 * preserving ordering per order.</p>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderEventProducer {

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Value("${kafka.topics.order-created}")
    private String orderCreatedTopic;

    @Value("${kafka.topics.order-cancelled}")
    private String orderCancelledTopic;

    /**
     * Publishes an ORDER_CREATED event.
     *
     * @param event the order event to publish
     */
    public void publishOrderCreated(OrderEvent event) {
        publish(orderCreatedTopic, event);
    }

    /**
     * Publishes an ORDER_CANCELLED event.
     *
     * @param event the order event to publish
     */
    public void publishOrderCancelled(OrderEvent event) {
        publish(orderCancelledTopic, event);
    }

    private void publish(String topic, OrderEvent event) {
        log.debug("Publishing event [{}] to topic [{}]", event.getEventId(), topic);

        CompletableFuture<SendResult<String, OrderEvent>> future =
                kafkaTemplate.send(topic, event.getOrderId(), event);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish event [{}] to topic [{}]: {}",
                        event.getEventId(), topic, ex.getMessage());
            } else {
                log.info("Published event [{}] to topic [{}] partition [{}] offset [{}]",
                        event.getEventId(),
                        topic,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }
}
