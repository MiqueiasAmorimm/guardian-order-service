# Guardian — Order Service

Microservice responsible for order management in an event-driven e-commerce system. Communicates with the catalog-service to validate product existence and get its price before creating an order, publishes `order.created` to Kafka (through a transactional outbox), and consumes `payment.approved` to update the order status.

## Tech Stack

- Java 17
- Spring Boot 3.5.x
- Spring Data JPA
- PostgreSQL 16
- Flyway
- Docker
- Lombok
- RestTemplate
- Apache Kafka (Spring Kafka)
- Testcontainers (integration tests)

## Architecture

The project follows a layered architecture with clear separation of concerns:

- **domain** → `Order` entity with business rules, `OrderStatus` enum and `OrderStatusTransitionValidator`
- **application** → use cases representing system actions
- **infrastructure** → JPA repository, HTTP client (`CatalogClient`), outbox (`OutboxEvent`, `OutboxEventRepository`, `OutboxRelay`), and Kafka (`OrderCreatedEvent`, `PaymentApprovedEvent`, `PaymentApprovedConsumer`)
- **web** → REST controllers, DTOs, and global error handling

### Technical Decisions

- **UUID** as ID instead of Long — avoids collision between microservices
- **Flyway** instead of ddl-auto — schema version control
- **RestTemplate** for synchronous HTTP communication with catalog-service
- **Separate database** — each microservice owns its data (database per service pattern)
- **Environment variables** — credentials and URLs configured via environment variables
- **OrderStatus enum with transition validation** — prevents invalid status changes and out-of-order event handling (see DECISIONS.md)
- **Order moves to `AWAITING_PAYMENT` before it is saved and published** — the state is already correct when the payment-service answers
- **Catalog call outside the transaction** — `TransactionTemplate` limits the transaction to the database work, so a slow catalog-service does not hold a database connection
- **Transactional outbox** — the order and its `order.created` event are saved in the same database transaction, and a relay publishes the event to Kafka afterwards, so neither can be lost without the other
- **Apache Kafka** — order-service publishes `order.created` and consumes `payment.approved`, so it never waits for the payment-service
- **Own copy of `PaymentApprovedEvent`** — no shared code with payment-service; only the JSON contract connects them

## Configuration

| Property | Description | Default |
|---|---|---|
| `DB_URL` | Database URL | `jdbc:postgresql://localhost:5434/guardian_order` |
| `DB_USERNAME` | Database username | `guardian` |
| `DB_PASSWORD` | Database password | `guardian` |
| `CATALOG_SERVICE_URL` | Base URL of catalog-service | `http://localhost:8081` |
| `CATALOG_CONNECT_TIMEOUT_MS` | Connect timeout for calls to catalog-service, in milliseconds | `2000` |
| `CATALOG_READ_TIMEOUT_MS` | Read timeout for calls to catalog-service, in milliseconds | `5000` |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker address | `localhost:9092` |

## How to Run

### Prerequisites
- Docker
- Java 17
- catalog-service running on port 8081
- payment-service running on port 8083 (to see the full cycle)

### Starting the infrastructure

The `docker-compose.yml` lives in the catalog-service repository. From that folder:

```bash
docker-compose up -d
```

This starts the PostgreSQL instances (catalog, order and payment) and the Kafka broker.

### Running the application

```bash
./mvnw spring-boot:run "-Dspring-boot.run.profiles=dev"
```

The application runs on port `8082`.

## Endpoints

### List all orders

GET /orders

Returns `200 OK` with a page of orders.

### Get order by ID

GET /orders/{id}

Returns `200 OK` with the order or `404 Not Found`.

### Create order

POST /orders

```json
{
    "productId": "uuid-of-existing-product",
    "quantity": 2
}
```
Returns `201 Created` with the created order (status `AWAITING_PAYMENT`), `400 Bad Request` if the product does not exist in catalog-service, or `503 Service Unavailable` if catalog-service cannot be reached.

### Update order status

PATCH /orders/{id}/status

```json
{
    "status": "AWAITING_PAYMENT"
}
```
Returns `200 OK` with the updated order, or `400 Bad Request` if the status transition is invalid. Returns `404 Not Found` if order not found.

## Communication

This service communicates with **catalog-service** via REST:

POST /orders
→ Retrieves the product and its price: GET http://localhost:8081/products/{productId} (before any transaction is opened)
→ Creates the order, moves it to `AWAITING_PAYMENT` and saves it together with an `order.created` event in the outbox table, inside one transaction
→ If the product is not found (404 from catalog-service): returns 400 Bad Request
→ If catalog-service is unreachable or fails (connection error, 5xx): returns 503 Service Unavailable

This service also uses **Apache Kafka**:

- **Publishes** `order.created` — through the outbox: the event is saved with the order, and a relay publishes it to Kafka about once a second. It carries the order ID, the order total (price × quantity), the currency and a timestamp. Consumed by payment-service.
- **Consumes** `payment.approved` — published by payment-service when a payment is approved. The order is moved to `APPROVED` by `ApproveOrderUseCase`.

Example `payment.approved` payload:

```json
{
  "orderId": "7508a9dc-1f38-4d1b-ae7b-99dc042b583a",
  "paymentId": "dc5644b2-de66-43d8-9d13-8ed362cca1e3",
  "amount": 200.00,
  "currency": "BRL"
}
```

An approval for an order that is already `APPROVED` is ignored with a warning. One that is not allowed (for example, an order still in `CREATED`) is refused by the state machine, the error is logged and the consumer keeps reading the next messages.

## Known limitations

- The Kafka consumer has no automated test yet. The move to `AWAITING_PAYMENT`, `ApproveOrderUseCase`, the transition rules, `CatalogClient` and `OutboxRelay` have unit tests.
- `payment.rejected` is not consumed yet.
- The outbox has integration tests with a real PostgreSQL and Kafka (Testcontainers), but the full cycle with payment-service was only checked by hand. Published outbox rows are never deleted, and with more than one instance the same event could be sent twice (the payment-service consumer is idempotent).
- A slow catalog-service still holds a request thread for up to the read timeout, but no database connection. Checked by hand with a pool of 2 connections and three slow `POST /orders`: `GET /orders` kept answering in 0.03 s (4.7 s with the previous `@Transactional` version). Single runs, not an automated test.
- No retry or circuit breaker for catalog-service failures. Any non-404 failure of the catalog call (including other 4xx) is reported as 503.

## Testing

Unit tests implemented with JUnit 5 and Mockito, covering the use cases, the order status transition rules, the catalog client and the outbox relay (18 tests):

- `CreateOrderUseCase` — product exists (the order comes back as `AWAITING_PAYMENT`), product not found (exception, and no transaction is opened, nothing is saved and nothing is published), and the `order.created` event saved in the outbox carries the order total (price × quantity) and the currency
- `GetOrderByIdUseCase` — order found and order not found
- `GetAllOrdersUseCase` — returns all orders
- `UpdateOrderStatusUseCase` — status updated successfully and order not found
- `ApproveOrderUseCase` — an already approved order is ignored (nothing is saved), and an order awaiting payment is approved and saved
- `OrderStatusTransitionValidator` — allows `CREATED → AWAITING_PAYMENT` and `AWAITING_PAYMENT → APPROVED`, and refuses `CREATED → APPROVED`
- `CatalogClient` — catalog down becomes `CatalogUnavailableException` (503), and a 404 from the catalog becomes `IllegalArgumentException` (400)
- `OutboxRelay` — an event is marked as published and saved only after Kafka confirms; if Kafka fails the event is not marked, and the cycle stops at the first failure to keep the order

Integration tests (3 tests) use Testcontainers with a real PostgreSQL 16 and a real Kafka. Only `CatalogClient` is mocked:

- `IntegrationSetupTest` — the application starts against the real containers and the Flyway migrations are applied
- `OrderOutboxIntegrationTest` — creating an order saves it as `AWAITING_PAYMENT` and the `order.created` event reaches the Kafka topic with the order ID as key, the order total and the currency, and the outbox row gets its `published_at`
- `OrderOutboxIntegrationTest` — with Kafka paused, the order is still saved and the event stays unpublished; when Kafka comes back, the event is published and marked

Run tests:
```bash
./mvnw test
```

The integration tests need Docker running. The first run downloads the PostgreSQL and Kafka images.

## CI

GitHub Actions runs all tests, unit and integration, automatically on every push to master.

## Related repositories

- [catalog-service](https://github.com/MiqueiasAmorimm/guardian-ecommerce) — product catalog, and where the shared `docker-compose.yml` lives
- [payment-service](https://github.com/MiqueiasAmorimm/guardian-payment-service) — consumes `order.created`, stores the payment and publishes `payment.approved`

## API Documentation

Swagger UI is available when the application is running:
`http://localhost:8082/swagger-ui/index.html`