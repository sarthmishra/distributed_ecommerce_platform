# Distributed E-Commerce Platform

A Spring Boot backend demonstrating **event-driven architecture, the Transactional Outbox Pattern, Saga orchestration, Kafka-based asynchronous communication, Dead Letter Topic (DLT) retry handling, concurrency-safe inventory management, double-entry ledger accounting, and PostgreSQL persistence**.

The project is implemented as a **modular monolith** that uses distributed-system patterns internally. It is designed to model how an e-commerce backend coordinates orders, payments, inventory, and asynchronous messaging reliably.

---

## 1. Project Overview

In distributed architectures, managing multi-step business transactions across distinct domain boundaries presents reliability challenges: dual-write inconsistencies, duplicate message deliveries, race conditions during inventory allocation, and lack of distributed ACID transactions.

This project implements a backend solution within a modular monolith structure using proven distributed-system patterns:
- **Transactional Outbox** to eliminate dual-write hazards between database state and message broker events.
- **Orchestrated Saga Pattern** to coordinate multi-step transactions across Orders, Payments, and Inventory with compensating refund capabilities.
- **Pessimistic Locking** on database rows to prevent inventory overselling under high concurrency.
- **Double-Entry Financial Ledger** ensuring balanced debit/credit accounting for all customer and merchant wallet movements.
- **Idempotency Guards** at both message-handling and database levels to prevent double-charging or duplicate side-effects from Kafka redeliveries.
- **Consumer Retry & Dead Letter Topic (DLT)** for resilient failure handling and unprocessable message routing.

---

## 2. Key Features

- **Spring Boot 3 Backend**: Built on Java 21 and Spring Boot 3.4.2.
- **RESTful Endpoints**: Clean API contracts for product creation, order placement, and ledger account management.
- **Spring Data JPA & Hibernate**: Entity lifecycle management and customized dialect handling.
- **Dual Database Strategy**:
   - **PostgreSQL**: Production-grade relational database for persistent development and integration verification.
   - **H2 (In-Memory)**: Fast execution environment for unit and component-level testing.
- **Transactional Outbox Pattern**: Atomic persistence of domain state (`Order`) and events (`OutboxEvent`) in a single database transaction, published to Kafka via a scheduled poller (`OutboxPublisherService`).
- **Apache Kafka Messaging**: Asynchronous event-driven communication decoupling the order creation, payment, and inventory domains.
- **Saga Orchestrator**: State-machine orchestration managing the order lifecycle across `PENDING`, `PAYMENT_COMPLETED`, `PAYMENT_FAILED`, `COMPLETED`, and `CANCELLED`.
- **Compensating Transactions**: Automatic refund execution via ledger reversal when downstream inventory reservation fails.
- **Pessimistic Concurrency Control**: `@Lock(LockModeType.PESSIMISTIC_WRITE)` to enforce row-level locking on inventory (`SELECT ... FOR UPDATE`).
- **Double-Entry Financial Ledger**: Immutable journal and ledger entries enforcing zero-sum financial integrity (`Debits == Credits`).
- **State-Based & Key-Based Idempotency**: Order status checks prevent redundant Saga transitions, while `IdempotencyService` caches API response payloads against idempotency keys.
- **Kafka Consumer Error Handling**: Spring Kafka `DefaultErrorHandler` configured with fixed backoff retries (3 total attempts) and `DeadLetterPublishingRecoverer` routing failed messages to `orders.dlt` with error headers.
- **Comprehensive Test Suite**: 45 automated tests spanning unit tests, Spring context integration tests, embedded Kafka message flow tests, retry/DLT tests, real REST end-to-end flow, and live PostgreSQL persistence tests.

---

## 3. Architecture

```mermaid
flowchart TD
    subgraph ClientLayer [Client]
        Client[HTTP Client / Frontend]
    end

    subgraph OrderDomain [Order Service]
        Controller[OrderController<br/>POST /api/v1/orders]
        OrderSvc[OrderService]
    end

    subgraph DatabaseLayer [Relational Storage - PostgreSQL / H2]
        OrderTable[(orders)]
        OutboxTable[(outbox_events)]
        InventoryTable[(products)]
        LedgerTable[(accounts / journal_entries / ledger_entries)]
        IdempotencyTable[(idempotent_records)]
    end

    subgraph OutboxWorker [Outbox Relaying]
        OutboxPublisher[OutboxPublisherService<br/>@Scheduled Poller]
    end

    subgraph MessagingLayer [Apache Kafka Broker]
        TopicCreated[orders.created]
        TopicPaid[payments.completed]
        TopicPayFailed[payments.failed]
        TopicReserved[inventory.reserved]
        TopicInvFailed[inventory.failed]
        TopicDLT[orders.dlt]
    end

    subgraph SagaLayer [Saga Orchestration]
        Saga[SagaOrchestrator]
        ErrorHandler[DefaultErrorHandler<br/>FixedBackOff: 2 Retries]
        DLTRecoverer[DeadLetterPublishingRecoverer]
    end

    subgraph PaymentDomain [Payment & Ledger Subsystem]
        LedgerSvc[LedgerService]
    end

    subgraph InventoryDomain [Inventory Subsystem]
        InventorySvc[InventoryService]
    end

    %% Client flow
    Client -->|1. Create Order Request| Controller
    Controller --> OrderSvc

    %% Atomic local transaction
    OrderSvc -->|2. Atomic DB Transaction| OrderTable
    OrderSvc -->|2. Atomic DB Transaction| OutboxTable

    %% Outbox Poller
    OutboxTable -.->|3. Poll Unprocessed| OutboxPublisher
    OutboxPublisher -->|4. Publish Event| TopicCreated

    %% Saga Flow Step 1: Payment
    TopicCreated -->|5. Consume| Saga
    Saga -->|6. Debit Customer / Credit Merchant| LedgerSvc
    LedgerSvc --> LedgerTable
    Saga -->|7a. Payment Success| TopicPaid
    Saga -->|7b. Payment Failed| TopicPayFailed

    %% Saga Flow Step 2: Inventory
    TopicPaid -->|8. Consume| Saga
    Saga -->|9. Reserve Stock with Pessimistic Lock| InventorySvc
    InventorySvc --> InventoryTable
    Saga -->|10a. Stock Reserved| TopicReserved
    Saga -->|10b. Stock Insufficient| TopicInvFailed

    %% Compensation
    TopicInvFailed -->|11. Trigger Compensation| Saga
    Saga -->|12. Execute Refund Transfer| LedgerSvc

    %% Error Handling & DLT
    Saga -.->|Listener Exception| ErrorHandler
    ErrorHandler -->|Exhausted Retries| DLTRecoverer
    DLTRecoverer -->|Publish with Headers| TopicDLT
```

> **Note on Architecture**: The project is structured as a **modular monolith** with clear domain separation (`order`, `payment`, `inventory`, `outbox`, `event`, `saga`). It does not deploy domains as independent microservice artifacts; instead, it demonstrates distributed architectural patterns inside a unified Spring Boot application.

---

## 4. Distributed-System Patterns

### Transactional Outbox Pattern
Writing to a database and publishing an event to a message broker cannot be combined in a single ACID transaction without two-phase commit (2PC) protocols, which introduce performance and availability bottlenecks.
* **Mechanism**: When an order is placed, `OrderService` inserts the `Order` record and an `OutboxEvent` record into the database within the same `@Transactional` boundary.
* **Guarantee**: If the transaction succeeds, the event is guaranteed to be in the database. `OutboxPublisherService` periodically queries unprocessed events (`processed = false`), publishes them to Kafka, and marks them processed upon broker acknowledgment.

### Saga Orchestration Pattern
Long-running business workflows spanning multiple domains avoid distributed database locks by using an orchestrator that coordinates a series of local transactions:
1. **Step 1 (Payment)**: On `OrderCreatedEvent`, the orchestrator charges the customer's wallet and updates the order to `PAYMENT_COMPLETED`.
2. **Step 2 (Inventory Allocation)**: On `PaymentCompletedEvent`, the orchestrator reserves stock for the requested SKU and marks the order `COMPLETED`.
3. **Compensating Action (Refund)**: If stock reservation fails, an `InventoryFailedEvent` is published. The orchestrator intercepts this event, issues a reverse transfer from the merchant back to the customer, and transitions the order to `CANCELLED`.

### Idempotency
Message brokers provide at-least-once delivery guarantees, meaning duplicate events can occur during network blips or consumer rebalances:
* **Saga State Guards**: `SagaOrchestrator` checks the current order status prior to processing. `handleOrderCreated` only processes orders in `PENDING` status; `handlePaymentCompleted` only processes orders in `PAYMENT_COMPLETED` status; compensating refunds skip orders that are already `CANCELLED`.
* **Idempotent API Cache**: `IdempotencyService` records incoming request hashes against a unique `idempotencyKey` in the `idempotent_records` table, returning cached responses for identical duplicate requests.

### Pessimistic Concurrency Control
To prevent overselling when multiple customers concurrently purchase the same item:
* `ProductRepository.findBySkuWithLock()` executes `@Lock(LockModeType.PESSIMISTIC_WRITE)`.
* In PostgreSQL, this translates to `SELECT ... FOR UPDATE` (or `FOR NO KEY UPDATE`), preventing race conditions by serializing concurrent updates at the database row level.

### Double-Entry Financial Ledger
Financial movements are tracked using immutable accounting records:
* Every financial operation creates a `JournalEntry` containing at least two balanced `LedgerEntry` lines: one debit and one credit.
* Account balances are derived mathematically from ledger entries (`Credits - Debits` for liabilities/wallets, `Debits - Credits` for assets/settlement).

### Kafka Retry & Dead Letter Topic (DLT)
To handle transient and permanent consumer errors:
* `KafkaErrorConfig` configures a Spring Kafka `DefaultErrorHandler` with `FixedBackOff(1000L, 2L)` (1 initial attempt + 2 retries, 1-second delay).
* If all retries fail, `DeadLetterPublishingRecoverer` forwards the unprocessable message to `orders.dlt`.
* Original metadata is preserved in Kafka headers: `kafka_dlt-original-topic`, `kafka_dlt-exception-message`, and `kafka_dlt-exception-stacktrace`.

---

## 5. Technology Stack

| Category | Technology | Version / Specification |
| :--- | :--- | :--- |
| **Language** | Java | OpenJDK 21 |
| **Framework** | Spring Boot | 3.4.2 |
| **Data Access** | Spring Data JPA / Hibernate | Hibernate 6 (Spring Boot Starter JPA) |
| **Message Broker** | Apache Kafka | Spring Kafka 3.3.2 / Confluent Platform 7.5.0 |
| **Relational Database** | PostgreSQL | PostgreSQL 16 (Alpine Container) |
| **In-Memory Database** | H2 Database | 2.3.232 (Test scope / default profile) |
| **Testing** | JUnit 5, Spring Boot Test | JUnit Jupiter 5.11.4 |
| **Embedded Testing** | Spring Kafka Test, Awaitility | EmbeddedKafka Broker, Awaitility 4.2.2 |
| **Containerization** | Docker, Docker Compose | Compose file version 3.8 |
| **Build Tool** | Apache Maven | 3.9+ |

---

## 6. Database Architecture

### Entities

| Entity | Table Name | Purpose | Key Attributes |
| :--- | :--- | :--- | :--- |
| **Order** | `orders` | Order state and customer purchase details | `orderNumber`, `customerEmail`, `productSku`, `quantity`, `totalAmount`, `status`, `version` |
| **Product** | `products` | Product catalog and inventory stock tracking | `sku`, `name`, `price`, `stockQuantity` |
| **Account** | `accounts` | Double-entry financial account definition | `accountNumber`, `userEmail`, `accountType` (`CUSTOMER_WALLET`, `MERCHANT_REVENUE`, `SYSTEM_SETTLEMENT`) |
| **JournalEntry** | `journal_entries` | Transaction grouping container | `transactionId`, `description`, `createdAt` |
| **LedgerEntry** | `ledger_entries` | Individual debit/credit balance line | `entryType` (`DEBIT`, `CREDIT`), `amount`, `account_id`, `journal_entry_id` |
| **OutboxEvent** | `outbox_events` | Transactional outbox event records | `aggregateType`, `aggregateId`, `eventType`, `payload` (TEXT), `processed` |
| **IdempotentRecord** | `idempotent_records` | Request/response cache for idempotent operations | `idempotencyKey`, `requestHash`, `responseCode`, `responseBody` (TEXT) |

### Environment Configuration

* **Default Profile (H2 In-Memory)**: Configured in `src/main/resources/application.yml`. Runs in-memory with `H2Dialect` for rapid development and isolated automated unit/integration test runs.
* **PostgreSQL Profile (`postgres`)**: Configured in `src/main/resources/application-postgres.yml`. Connects to PostgreSQL using `PostgreSQLDialect` with `hibernate.ddl-auto: update`.

Docker Compose activates the `postgres` profile for you. See [Running the Project](#10-running-the-project).

---

## 7. Kafka & Event Flow

### Topics

| Topic Name | Producer | Consumer | Payload |
| :--- | :--- | :--- | :--- |
| `orders.created` | `OutboxPublisherService` | `SagaOrchestrator`, `EventConsumer` | `OrderCreatedEvent` |
| `payments.completed` | `SagaOrchestrator` | `SagaOrchestrator`, `EventConsumer` | `PaymentCompletedEvent` |
| `payments.failed` | `SagaOrchestrator` | `EventConsumer` | `PaymentFailedEvent` |
| `inventory.reserved` | `SagaOrchestrator` | `EventConsumer` | `InventoryReservedEvent` |
| `inventory.failed` | `SagaOrchestrator` | `SagaOrchestrator`, `EventConsumer` | `InventoryFailedEvent` |
| `orders.dlt` | `DeadLetterPublishingRecoverer` | `EventConsumer` | Original event payload with failure headers |

---

## 8. Saga Lifecycle & State Transitions

### Happy Path (Order Success)

```text
[POST /api/v1/orders]
       │
       ▼
   (PENDING) ──► OutboxEvent persisted atomically
       │
       ▼ [orders.created]
   Saga Step 1: Debit customer wallet, credit merchant
       │
       ▼
(PAYMENT_COMPLETED)
       │
       ▼ [payments.completed]
   Saga Step 2: Pessimistic lock product SKU & decrement stock
       │
       ▼
  (COMPLETED) ──► [inventory.reserved]
```

### Compensating Failure Path (Insufficient Stock)

```text
[POST /api/v1/orders]
       │
       ▼
   (PENDING)
       │
       ▼ [orders.created]
   Saga Step 1: Payment completes
       │
       ▼
(PAYMENT_COMPLETED)
       │
       ▼ [payments.completed]
   Saga Step 2: Stock check fails (requested > stockQuantity)
       │
       ▼ [inventory.failed]
   Compensating Action: Reverse transfer (Debit merchant, credit customer)
       │
       ▼
  (CANCELLED) ──► Customer balance fully restored
```

### Payment Failure Path (Insufficient Funds)

```text
[POST /api/v1/orders]
       │
       ▼
   (PENDING)
       │
       ▼ [orders.created]
   Saga Step 1: Wallet balance is too low
       │
       ▼
(PAYMENT_FAILED) ──► OutboxEvent ──► [payments.failed]
```

No money moves and no stock is reserved. `LedgerService.recordTransfer` uses `noRollbackFor = InsufficientFundsException.class`, so the failed status and its outbox event can still be committed.

---

## 9. Automated Testing Suite

The repository has **45 automated tests**. All passed in a local `mvn clean verify` run with PostgreSQL 16 in Docker (December 2026).

- **Domain:** inventory, order and ledger service behaviour.
- **Saga:** happy path, compensating refund and insufficient-funds failure.
- **Messaging:** outbox publishing, Kafka event flow, retries and the Dead Letter Topic.
- **Security & API:** authentication, production configuration and OpenAPI/Swagger.
- **Observability:** correlation IDs and metrics.
- **End to end:** order creation through the REST API.
- **PostgreSQL:** order and outbox persistence, row locking, ledger transfers and idempotency records.

---

## 10. Running the Project

### Prerequisites
- Docker with Docker Compose v2
- Java 21+ and Maven 3.9+ (for running tests)

### 1. Configure secrets
Create a `.env` file in the project root. Never commit it.

```properties
POSTGRES_PASSWORD=choose-a-strong-password
JWT_SECRET=replace-with-a-random-secret-of-at-least-32-characters
```

PostgreSQL applies `POSTGRES_PASSWORD` only when it first creates its data volume.

### 2. Start the full stack

```bash
docker compose up -d --build
```

The application runs on `http://localhost:8080`. Dependency ports are not published to the host.

To stop it cleanly, keeping your data:

```bash
docker compose stop
```

### 3. Run the tests
The PostgreSQL tests need a local port. Create `docker-compose.local.yml`:

```yaml
services:
  postgres:
    ports:
      - "127.0.0.1:5433:5432"
```

Start PostgreSQL:

```bash
docker compose -f docker-compose.yml -f docker-compose.local.yml up -d postgres
```

Load your secrets (use letters and numbers so the shell reads them correctly):

```bash
set -a; source .env; set +a
```

Run all tests:

```bash
env -u SPRING_DATASOURCE_URL -u SPRING_DATASOURCE_USERNAME -u JWT_SECRET SPRING_DATASOURCE_PASSWORD="$POSTGRES_PASSWORD" mvn clean verify -DSPRING_DATASOURCE_URL="jdbc:postgresql://127.0.0.1:5433/ecommercedb"
```

---

## 11. Example Scenarios

### Scenario A: Successful Order Placement

1. **Initial Setup**:
   - Product: `SKU = PHONE-15`, Stock = `10`, Price = `₹1,000.00`
   - Customer Wallet (`alice@example.com`): `₹5,000.00`
2. **Action**:
   - Client sends `POST /api/v1/orders` with `{ "customerEmail": "alice@example.com", "productSku": "PHONE-15", "quantity": 2 }`
3. **Result**:
   - Order created in `PENDING` status; total = `₹2,000.00`.
   - Outbox event published to `orders.created`.
   - Saga initiates payment: Alice debited `₹2,000.00` (balance $\to$ `₹3,000.00`), merchant credited `₹2,000.00`.
   - Order moves to `PAYMENT_COMPLETED`.
   - Saga reserves stock: Product stock decremented from `10` to `8`.
   - Order moves to `COMPLETED`.

### Scenario B: Insufficient Stock Compensating Refund

1. **Initial Setup**:
   - Product: `SKU = LAPTOP-PRO`, Stock = `1`, Price = `₹2,000.00`
   - Customer Wallet (`bob@example.com`): `₹10,000.00`
2. **Action**:
   - Client sends `POST /api/v1/orders` with `{ "customerEmail": "bob@example.com", "productSku": "LAPTOP-PRO", "quantity": 5 }`
3. **Result**:
   - Order created in `PENDING` status; total = `₹10,000.00`.
   - Saga Step 1 succeeds: Bob debited `₹10,000.00` (balance $\to$ `₹0.00`), Order moves to `PAYMENT_COMPLETED`.
   - Saga Step 2 fails: Stock check detects only `1` available (needs `5`). `InventoryFailedEvent` is emitted.
   - Compensating Refund triggered: Merchant debited `₹10,000.00`, Bob credited `₹10,000.00` (balance restored $\to$ `₹10,000.00`).
   - Order status updated to `CANCELLED`.

---

## 12. Project Structure

```text
src/
├── main/java/com/ecommerce/platform/
│   ├── common/      Shared DTOs, exceptions and utilities
│   ├── event/       Kafka configuration, events and consumers
│   ├── inventory/   Products and stock reservation
│   ├── order/       Order API and lifecycle
│   ├── outbox/      Transactional outbox publisher
│   ├── payment/     Ledger, transfers and idempotency
│   ├── saga/        Saga orchestration
│   └── security/    JWT authentication and authorization
├── main/resources/  Application configuration
└── test/            Unit and integration tests
```

---

## 13. Security, OpenAPI & Observability

- **Authentication & Authorization**: Spring Security with stateless Bearer JWT token validation, BCrypt password hashing, `ROLE_CUSTOMER` / `ROLE_ADMIN` RBAC, and strict resource ownership checks (`Order`, `Account`).
- **OpenAPI 3.0 & Swagger UI**: Interactive API documentation generated via Springdoc WebMVC UI with Bearer JWT security scheme.
   - **Swagger UI**: `http://localhost:8080/swagger-ui/index.html`
   - **OpenAPI JSON Spec**: `http://localhost:8080/v3/api-docs`
- **Correlation ID Tracing**: Request correlation tracking via `X-Correlation-ID` header, propagated through `MDC` into log statements and persisted into `OutboxEvent` metadata.
- **Production Metrics**: Micrometer counter and timer instrumentation tracking order creation, outbox publishing, and saga execution metrics exported at `GET /actuator/metrics`.

---

## 14. Configuration & Operations

### Environment Variables

| Variable | Description | Default |
| :--- | :--- | :--- |
| `POSTGRES_PASSWORD` | Database password used by Docker Compose | None, required |
| `JWT_SECRET` | Secret for signing JWT tokens | None, required |
| `POSTGRES_USER` | Database user used by Docker Compose | `postgres` |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker address | `localhost:9092` (Compose sets `kafka:29092`) |
| `JWT_EXPIRATION_MS` | Token lifetime in milliseconds | `86400000` |
| `ADMIN_EMAIL` | Email of the admin created at startup | None, optional |
| `ADMIN_PASSWORD` | Password for that admin | None, optional |

### Health & API Documentation
- Health: `GET http://localhost:8080/actuator/health`
- Metrics: `GET http://localhost:8080/actuator/metrics` (requires `ROLE_ADMIN`)
- Swagger UI: `http://localhost:8080/swagger-ui/index.html`

### Troubleshooting
- **Password authentication failed:** the existing database volume may hold an older password. Changing `.env` does not update it.
- **Kafka exits with `NodeExists`:** ZooKeeper still holds the previous broker registration. Wait a short while, then run `docker compose up -d` again. Stopping with `docker compose stop` helps avoid this.

---

## Author

**Sarth Mishra**
B.Tech Computer Science & Engineering