package ir.aliakrami.orderevent.controller;

import ir.aliakrami.orderevent.dto.CreateOrderRequest;
import ir.aliakrami.orderevent.model.OrderEvent;
import ir.aliakrami.orderevent.producer.OrderEventProducer;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * REST API for triggering order events.
 * In a production system the service layer would sit between controller and producer.
 */
@Slf4j
@RestController
@RequestMapping("/api/v1/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderEventProducer producer;

    /**
     * POST /api/v1/orders
     * Creates a new order and publishes an ORDER_CREATED event to Kafka.
     */
    @PostMapping
    public ResponseEntity<Map<String, String>> createOrder(
            @Valid @RequestBody CreateOrderRequest request) {

        String orderId  = UUID.randomUUID().toString();
        String eventId  = UUID.randomUUID().toString();

        OrderEvent event = OrderEvent.builder()
                .eventId(eventId)
                .orderId(orderId)
                .customerId(request.getCustomerId())
                .eventType(OrderEvent.EventType.ORDER_CREATED)
                .status(OrderEvent.OrderStatus.PENDING)
                .totalAmount(request.getTotalAmount())
                .currency(request.getCurrency())
                .occurredAt(Instant.now())
                .build();

        producer.publishOrderCreated(event);

        log.info("Order created: orderId=[{}] customerId=[{}]", orderId, request.getCustomerId());

        return ResponseEntity
                .status(HttpStatus.ACCEPTED)
                .body(Map.of(
                        "orderId", orderId,
                        "eventId", eventId,
                        "status",  "PENDING"
                ));
    }

    /**
     * DELETE /api/v1/orders/{orderId}
     * Cancels an existing order and publishes an ORDER_CANCELLED event to Kafka.
     */
    @DeleteMapping("/{orderId}")
    public ResponseEntity<Map<String, String>> cancelOrder(
            @PathVariable String orderId,
            @RequestParam String customerId) {

        String eventId = UUID.randomUUID().toString();

        OrderEvent event = OrderEvent.builder()
                .eventId(eventId)
                .orderId(orderId)
                .customerId(customerId)
                .eventType(OrderEvent.EventType.ORDER_CANCELLED)
                .status(OrderEvent.OrderStatus.CANCELLED)
                .occurredAt(Instant.now())
                .build();

        producer.publishOrderCancelled(event);

        log.info("Order cancelled: orderId=[{}]", orderId);

        return ResponseEntity
                .status(HttpStatus.ACCEPTED)
                .body(Map.of(
                        "orderId", orderId,
                        "eventId", eventId,
                        "status",  "CANCELLED"
                ));
    }
}
