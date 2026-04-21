package ir.aliakrami.orderevent;

import ir.aliakrami.orderevent.model.OrderEvent;
import ir.aliakrami.orderevent.producer.OrderEventProducer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration test using Spring's embedded Kafka broker.
 * No external Kafka instance required — runs fully in-process.
 */
@SpringBootTest
@DirtiesContext
@EmbeddedKafka(
        partitions = 1,
        topics = {"order.created", "order.cancelled"},
        brokerProperties = {"listeners=PLAINTEXT://localhost:9092", "port=9092"}
)
class OrderEventProducerIntegrationTest {

    @Autowired
    private OrderEventProducer producer;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Autowired
    private ConsumerFactory<String, OrderEvent> consumerFactory;

    @Test
    void publishOrderCreated_shouldLandOnOrderCreatedTopic() {
        OrderEvent event = OrderEvent.builder()
                .eventId(UUID.randomUUID().toString())
                .orderId(UUID.randomUUID().toString())
                .customerId("customer-001")
                .eventType(OrderEvent.EventType.ORDER_CREATED)
                .status(OrderEvent.OrderStatus.PENDING)
                .totalAmount(new BigDecimal("150.00"))
                .currency("USD")
                .occurredAt(Instant.now())
                .build();

        producer.publishOrderCreated(event);

        Map<String, Object> consumerProps =
                KafkaTestUtils.consumerProps("test-group", "true", embeddedKafka);

        ConsumerRecord<String, OrderEvent> received =
                KafkaTestUtils.getSingleRecord(
                        consumerFactory.createConsumer("test-group", "suffix"),
                        "order.created"
                );

        assertThat(received).isNotNull();
        assertThat(received.value().getOrderId()).isEqualTo(event.getOrderId());
        assertThat(received.value().getEventType()).isEqualTo(OrderEvent.EventType.ORDER_CREATED);
        assertThat(received.key()).isEqualTo(event.getOrderId());
    }
}
