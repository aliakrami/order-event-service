# order-event-service

A production-ready Spring Boot microservice skeleton demonstrating **event-driven architecture** with Apache Kafka. Designed as a clean, well-documented starting point for backend engineers building distributed systems.

---

## What this project demonstrates

| Concept | Implementation |
|---|---|
| Event-driven messaging | Apache Kafka producer & consumer |
| Message ordering guarantee | `orderId` used as partition key |
| Idempotent producer | `enable.idempotence=true`, `acks=all` |
| Input validation | Bean Validation (Jakarta) on REST DTOs |
| Structured error responses | `@RestControllerAdvice` global handler |
| Observability | Spring Actuator health/metrics endpoints |
| Integration testing | Embedded Kafka broker (no external dependency) |
| Local dev environment | Docker Compose with Kafka UI |

---

## Architecture overview

```
REST Client
    │
    ▼
OrderController          ← validates input, builds event
    │
    ▼
OrderEventProducer       ← publishes to Kafka topic (keyed by orderId)
    │
    ▼  (Kafka broker)
    │
    ▼
OrderEventConsumer       ← receives event, dispatches to handler
```

**Topics**

| Topic | Purpose |
|---|---|
| `order.created` | Published when a new order is placed |
| `order.cancelled` | Published when an order is cancelled |

Both topics use **3 partitions** and key messages by `orderId`, ensuring all events for the same order are processed in sequence by the same consumer.

---

## Tech stack

- **Java 17**
- **Spring Boot 3.2**
- **Spring Kafka 3.x**
- **Apache Kafka 7.6** (via Confluent images)
- **Lombok**
- **Maven**
- **Docker Compose**

---

## Getting started

### Prerequisites

- Java 17+
- Maven 3.8+
- Docker & Docker Compose

### 1. Start Kafka locally

```bash
docker-compose up -d
```

This starts:
- Kafka broker on `localhost:9092`
- Zookeeper on `localhost:2181`
- Kafka UI at [http://localhost:8090](http://localhost:8090) — browse topics and messages visually

### 2. Run the application

```bash
./mvnw spring-boot:run
```

The service starts on `http://localhost:8080`.

### 3. Verify health

```bash
curl http://localhost:8080/actuator/health
```

---

## API reference

### Create an order

```
POST /api/v1/orders
Content-Type: application/json

{
  "customerId": "customer-001",
  "totalAmount": 149.99,
  "currency": "USD"
}
```

**Response `202 Accepted`**
```json
{
  "orderId": "a3f1c2d4-...",
  "eventId": "b7e9a1f2-...",
  "status": "PENDING"
}
```

### Cancel an order

```
DELETE /api/v1/orders/{orderId}?customerId={customerId}
```

**Response `202 Accepted`**
```json
{
  "orderId": "a3f1c2d4-...",
  "eventId": "d2c8b3a1-...",
  "status": "CANCELLED"
}
```

### Validation error example

```
POST /api/v1/orders
{ "customerId": "", "totalAmount": -5, "currency": "INVALID" }
```

**Response `400 Bad Request`**
```json
{
  "status": 400,
  "error": "Validation Failed",
  "messages": [
    "customerId: must not be blank",
    "totalAmount: must be greater than zero",
    "currency: must be a 3-letter ISO code (e.g. USD)"
  ],
  "timestamp": "2025-04-01T10:00:00Z"
}
```

---

## Running tests

```bash
./mvnw test
```

The integration test uses **Spring's embedded Kafka broker** — no external Kafka instance needed. It verifies that a published event lands on the correct topic with the correct key and payload.

---

## Configuration

All configuration lives in `src/main/resources/application.yml`. Key properties:

| Property | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Override via environment variable |
| `kafka.topics.order-created` | `order.created` | Topic name for created orders |
| `kafka.topics.order-cancelled` | `order.cancelled` | Topic name for cancelled orders |
| `spring.kafka.producer.acks` | `all` | Durability guarantee |
| `spring.kafka.consumer.auto-offset-reset` | `earliest` | Start from beginning if no offset found |

---

## Project structure

```
src/
├── main/java/ir/aliakrami/orderevent/
│   ├── config/
│   │   └── KafkaTopicConfig.java       # topic declarations (partitions, replicas)
│   ├── controller/
│   │   └── OrderController.java        # REST endpoints
│   ├── dto/
│   │   └── CreateOrderRequest.java     # validated inbound payload
│   ├── exception/
│   │   └── GlobalExceptionHandler.java # consistent error responses
│   ├── model/
│   │   └── OrderEvent.java             # Kafka message schema
│   ├── producer/
│   │   └── OrderEventProducer.java     # publishes to Kafka
│   ├── consumer/
│   │   └── OrderEventConsumer.java     # consumes from Kafka
│   └── OrderEventServiceApplication.java
├── main/resources/
│   └── application.yml
└── test/java/ir/aliakrami/orderevent/
    └── OrderEventProducerIntegrationTest.java
```

---

## Design decisions

**Why `orderId` as the message key?**
Kafka guarantees ordering only within a partition. Using `orderId` as the key ensures all events for a given order (created → confirmed → cancelled) are routed to the same partition and processed in sequence by the same consumer instance.

**Why `acks=all` + `enable.idempotence=true`?**
In banking and financial systems, losing a message or processing it twice can have real consequences. These two settings together guarantee that a message is written to all in-sync replicas before the producer considers it sent, and that retries do not produce duplicates.

**Why `202 Accepted` instead of `201 Created`?**
The REST endpoint publishes an event and returns immediately — it does not wait for downstream processing to complete. `202 Accepted` correctly signals that the request has been received and will be processed asynchronously.

---

## Extending this skeleton

Some natural next steps if you want to build on this:

- Add a **Dead Letter Topic (DLT)** using `@RetryableTopic` for failed consumer messages
- Introduce **schema validation** with Confluent Schema Registry and Avro
- Add **distributed tracing** with Micrometer + Zipkin (trace a message end-to-end)
- Replace in-memory state with a **database** (Spring Data JPA + PostgreSQL)
- Add **API documentation** with SpringDoc OpenAPI (`/swagger-ui.html`)

---

## Author

**Ali Akrami** — Senior Backend Engineer specializing in Java microservices, distributed systems, and cloud-native architecture.

[LinkedIn](https://linkedin.com/in/aliakrami)
