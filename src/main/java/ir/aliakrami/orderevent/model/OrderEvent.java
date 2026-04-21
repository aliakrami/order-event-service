package ir.aliakrami.orderevent.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Represents an order domain event published to Kafka.
 * Designed to be immutable in production; setters kept for deserialization.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderEvent {

    private String eventId;         // UUID, set by producer
    private String orderId;         // Business order identifier
    private String customerId;
    private EventType eventType;
    private OrderStatus status;
    private BigDecimal totalAmount;
    private String currency;

    @JsonFormat(shape = JsonFormat.Shape.STRING)
    private Instant occurredAt;     // UTC timestamp of when the event occurred

    public enum EventType {
        ORDER_CREATED,
        ORDER_CANCELLED
    }

    public enum OrderStatus {
        PENDING,
        CONFIRMED,
        CANCELLED
    }
}
