# Apache Kafka with Go — Comprehensive Guide (VIBE TO LEARN)

> **Stack:** Apache Kafka · Zookeeper · Kafka UI · Go 1.22+ · Docker Compose

---

## Table of Contents

1. [What is Kafka?](#1-what-is-kafka)
2. [Core Concepts](#2-core-concepts)
3. [Project Structure](#3-project-structure)
4. [Quick Start](#4-quick-start)
5. [Go Implementation](#5-go-implementation)
6. [Additional Integrations](#6-additional-integrations)
7. [Common Patterns](#7-common-patterns)
8. [Best Practices](#8-best-practices)
9. [Useful CLI Commands](#9-useful-cli-commands)
10. [Troubleshooting](#10-troubleshooting)

---

## 1. What is Kafka?

Apache Kafka is a **distributed event-streaming platform** — a high-throughput, durable, fault-tolerant log that applications can write to (produce) and read from (consume).

| Use Case | Real-World Example |
|---|---|
| **Async microservice communication** | Order service → Inventory, Payment, Notification services |
| **Event sourcing** | Every change stored as an immutable event |
| **Change Data Capture (CDC)** | Sync PostgreSQL changes to Elasticsearch in real-time |
| **Log / metrics aggregation** | Centralise logs from 100 services into one pipeline |
| **Stream processing** | Fraud detection, real-time dashboards |

**Why Kafka instead of a regular message queue (RabbitMQ, SQS)?**

| Feature | Kafka | Traditional MQ |
|---|---|---|
| Message retention | Configurable (days/weeks) | Deleted after ACK |
| Consumer independence | Each group has its own offset | Shared queue |
| Replay | Yes — re-read old messages | No |
| Throughput | Millions of msgs/sec | Thousands |
| Ordering | Per partition | Limited |

---

## 2. Core Concepts

### Architecture

```
                          ┌─────────────────────────────────────────┐
                          │          Topic: "orders"                 │
                          │  ┌──────────┐ ┌──────────┐ ┌─────────┐ │
 Producer ──────────────► │  │Partition0│ │Partition1│ │Partition│ │
 (order-service)          │  │[0][1][2] │ │[0][1][2] │ │2[0][1]  │ │
                          │  └──────────┘ └──────────┘ └─────────┘ │
                          └───────┬─────────────────────────────────┘
                                  │
                    ┌─────────────┼──────────────┐
                    ▼             ▼               ▼
             Consumer Group  Consumer Group  Consumer Group
             "order-proc"    "analytics"     "notifications"
             (2 consumers)   (1 consumer)    (1 consumer)
```

### Key Terms

| Term | Description |
|---|---|
| **Broker** | A Kafka server. Stores topic data, serves producers & consumers |
| **Topic** | Named category for messages — like a database table |
| **Partition** | A topic is split into N ordered partitions for parallelism |
| **Offset** | Sequential integer ID of a message within a partition (immutable) |
| **Producer** | Application that publishes messages to a topic |
| **Consumer** | Application that reads messages from a topic |
| **Consumer Group** | Set of consumers sharing work on a topic. Each partition is read by exactly one consumer per group at a time |
| **Zookeeper** | Manages broker metadata and leader election (legacy; KRaft replaces it in Kafka 3.3+) |

### Partition Assignment in a Consumer Group

```
Topic "orders" — 3 partitions

Scenario A: 2 consumers in group "order-processor"
  Consumer-1  ←  Partition 0, Partition 1
  Consumer-2  ←  Partition 2

Scenario B: 3 consumers — perfect balance
  Consumer-1  ←  Partition 0
  Consumer-2  ←  Partition 1
  Consumer-3  ←  Partition 2

Scenario C: 4 consumers — one sits idle
  Consumer-1  ←  Partition 0
  Consumer-2  ←  Partition 1
  Consumer-3  ←  Partition 2
  Consumer-4  ←  (idle — no partition available)
```

> **Rule:** You cannot have more active consumers than partitions in a group.

### Message Keys and Ordering

```
Key = "order-42"  →  Hash → Partition 1  (always the same partition)
Key = "order-99"  →  Hash → Partition 0
Key = nil         →  Round-robin across partitions
```

Using a key guarantees **ordering per key** (all events for order-42 arrive in sequence).

### Delivery Semantics

| Semantic | How to achieve | Risk |
|---|---|---|
| **At-most-once** | Commit offset *before* processing | May lose messages on crash |
| **At-least-once** ✓ | Commit offset *after* processing | May process duplicates — make logic idempotent |
| **Exactly-once** | Kafka transactions (producer + consumer both transactional) | Complex; higher overhead |

This project uses **at-least-once** (the most common production choice).

---

## 3. Project Structure

```
kafka-experiment/
├── docker-compose.yml    ← Zookeeper + Kafka + Kafka UI
├── go.mod                ← Go module (kafka-go dependency)
├── Makefile              ← Shortcut commands
│
├── admin/
│   └── main.go           ← Create & list topics
│
├── producer/
│   └── main.go           ← Produces 1 Order event/second
│
├── consumer/
│   └── main.go           ← Consumes with manual commit (at-least-once)
│
└── kafka.md              ← This guide
```

---

## 4. Quick Start

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (with Compose v2)
- [Go 1.22+](https://go.dev/dl/)
- `make` — Windows users: install via [Git Bash](https://git-scm.com/) or [Chocolatey](https://chocolatey.org/) (`choco install make`)

### Step 1 — Start the stack

```bash
docker compose up -d
```

Wait ~30 seconds for Kafka to become healthy:

```bash
docker compose ps        # all services should show "healthy"
```

Open **Kafka UI** → http://localhost:8080

### Step 2 — Install Go dependencies

```bash
go mod tidy
```

### Step 3 — Create topics

```bash
go run ./admin
# Output:
#   Controller broker → localhost:9092
#   Topics created successfully
#   Available topics:
#     orders          partitions: 3
#     notifications   partitions: 2
#     orders.dlq      partitions: 1
```

### Step 4 — Open two terminals

**Terminal 1 — Consumer (start first)**

```bash
go run ./consumer
# Consumer started | broker=localhost:9092  topic=orders  group=order-processor-group
```

**Terminal 2 — Producer**

```bash
go run ./producer
# Producer started | broker=localhost:9092  topic=orders
# [PRODUCED] key=order-1    | id=   1  product=product-2  qty= 2  amount=$9.99
# [PRODUCED] key=order-2    | id=   2  product=product-3  qty= 3  amount=$19.98
```

Back in Terminal 1 you'll see the consumer receive each message.

### Step 5 — Observe in Kafka UI

1. Go to http://localhost:8080
2. Select cluster **local-dev**
3. Open **Topics → orders** → **Messages** tab — see all messages
4. Open **Consumer Groups → order-processor-group** — monitor lag

---

## 5. Go Implementation

### Library: `github.com/segmentio/kafka-go`

Pure Go (no CGo). Two popular alternatives:

| Library | CGo? | Notes |
|---|---|---|
| **segmentio/kafka-go** ✓ | No | Easy to use; pure Go |
| confluentinc/confluent-kafka-go | Yes | Wraps librdkafka; feature-rich |
| IBM/sarama | No | Mature; lower-level |

### Producer (`producer/main.go`)

```go
w := &kafka.Writer{
    Addr:         kafka.TCP(brokerAddr),
    Topic:        topic,
    Balancer:     &kafka.Hash{},      // same key → same partition
    RequiredAcks: kafka.RequireOne,   // leader ACK
}
```

**Key design choices:**

| Choice | Reason |
|---|---|
| `kafka.Hash{}` balancer | Routes by message key → ordering per order ID |
| `RequiredAcks: RequireOne` | Good balance of speed vs. durability |
| `context.WithTimeout(ctx, 10s)` | Prevents blocking forever on broker issues |
| Retry with 2s backoff | Handles transient network errors |

**Sending with headers:**

```go
msg := kafka.Message{
    Key:   []byte("order-42"),
    Value: jsonPayload,
    Headers: []kafka.Header{
        {Key: "content-type",   Value: []byte("application/json")},
        {Key: "source-service", Value: []byte("order-service")},
    },
}
w.WriteMessages(ctx, msg)
```

Headers are metadata attached to the message — useful for routing, tracing, and schema versioning. They do **not** need to be part of the JSON payload.

### Consumer (`consumer/main.go`)

```go
r := kafka.NewReader(kafka.ReaderConfig{
    Brokers:     []string{brokerAddr},
    Topic:       topic,
    GroupID:     groupID,
    StartOffset: kafka.FirstOffset,
})
```

**Manual commit loop (at-least-once):**

```go
msg, _ := r.FetchMessage(ctx)      // fetch but do NOT commit yet

err := processOrder(msg)           // run your business logic

if err == nil {
    r.CommitMessages(ctx, msg)     // commit AFTER success
}
// If process crashes before commit → message is redelivered ✓
```

**Scaling consumers:** just run more instances with the **same** `KAFKA_GROUP_ID`.  
Kafka rebalances partitions automatically.

```bash
# Terminal 1
KAFKA_GROUP_ID=order-processor go run ./consumer

# Terminal 2 (same group → load balanced)
KAFKA_GROUP_ID=order-processor go run ./consumer

# Terminal 3 (different group → independent copy of every message)
KAFKA_GROUP_ID=analytics go run ./consumer
```

### Admin (`admin/main.go`)

Topic creation must target the **controller broker** (not just any broker):

```go
conn, _         := kafka.Dial("tcp", brokerAddr)
controller, _   := conn.Controller()                     // find the leader
ctrlConn, _     := kafka.Dial("tcp", controllerAddr)     // dial it directly
ctrlConn.CreateTopics(topicConfigs...)
```

---

## 6. Additional Integrations

### Kafka UI (already in docker-compose.yml)

| Feature | Location in UI |
|---|---|
| Browse topics & messages | Topics → [topic name] → Messages |
| Monitor consumer lag | Consumer Groups → [group] |
| Produce test messages | Topics → [topic] → Produce Message |
| View broker config | Brokers |

### Schema Registry

Enforces schema contracts so producers and consumers never silently break each other.

**Add to `docker-compose.yml`:**

```yaml
schema-registry:
  image: confluentinc/cp-schema-registry:7.6.1
  container_name: schema-registry
  depends_on:
    kafka:
      condition: service_healthy
  ports:
    - "8081:8081"
  environment:
    SCHEMA_REGISTRY_HOST_NAME: schema-registry
    SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: kafka:29092
    SCHEMA_REGISTRY_LISTENERS: http://0.0.0.0:8081
```

**Go usage:**

```bash
go get github.com/riferrei/srclient
```

```go
srClient := srclient.CreateSchemaRegistryClient("http://localhost:8081")
schema, _ := srClient.GetLatestSchema("orders-value")
// serialize/deserialize with Avro or JSON Schema
```

### Prometheus + Grafana (Monitoring)

**Add to `docker-compose.yml`:**

```yaml
kafka-exporter:
  image: danielqsj/kafka-exporter:latest
  container_name: kafka-exporter
  command: ["--kafka.server=kafka:29092"]
  ports:
    - "9308:9308"

prometheus:
  image: prom/prometheus:latest
  container_name: prometheus
  ports:
    - "9090:9090"
  volumes:
    - ./prometheus.yml:/etc/prometheus/prometheus.yml

grafana:
  image: grafana/grafana:latest
  container_name: grafana
  ports:
    - "3000:3000"
  environment:
    GF_SECURITY_ADMIN_PASSWORD: admin
```

**`prometheus.yml`:**

```yaml
scrape_configs:
  - job_name: kafka
    static_configs:
      - targets: ["kafka-exporter:9308"]
```

**Key metrics to monitor:**

| Metric | Meaning | Alert when |
|---|---|---|
| `kafka_consumergroup_lag` | Messages not yet consumed | > 1000 (tune to your SLA) |
| `kafka_topic_partition_current_offset` | Producer throughput | — |
| `kafka_brokers` | Broker count | < expected |

### Debezium (Change Data Capture)

Streams every INSERT / UPDATE / DELETE from a database into Kafka automatically.

```yaml
debezium:
  image: debezium/connect:2.6
  container_name: debezium
  depends_on:
    kafka:
      condition: service_healthy
  ports:
    - "8083:8083"
  environment:
    BOOTSTRAP_SERVERS: kafka:29092
    GROUP_ID: debezium-group
    CONFIG_STORAGE_TOPIC: debezium.configs
    OFFSET_STORAGE_TOPIC: debezium.offsets
    STATUS_STORAGE_TOPIC: debezium.status
```

Register a connector via REST:

```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "postgres-connector",
    "config": {
      "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
      "database.hostname": "postgres",
      "database.port": "5432",
      "database.user": "postgres",
      "database.password": "secret",
      "database.dbname": "mydb",
      "table.include.list": "public.orders",
      "topic.prefix": "cdc"
    }
  }'
```

Every DB row change becomes a Kafka event on topic `cdc.public.orders`.

### OpenTelemetry Tracing

Propagate trace context through Kafka messages using headers:

```bash
go get go.opentelemetry.io/otel
go get go.opentelemetry.io/contrib/instrumentation/github.com/segmentio/kafka-go/otelsegmentio
```

---

## 7. Common Patterns

### Pattern 1: Event-Driven Microservices

```
order-service  ──[order.created]──►  Kafka  ──►  inventory-service
                                            ──►  payment-service
                                            ──►  notification-service
```

Each downstream service uses a **different consumer group** so they receive every event independently. They scale independently too.

### Pattern 2: Saga (Distributed Transaction)

Coordinates a multi-step transaction across services without a 2PC lock:

```
1. order-service   → publishes "order.created"
2. inventory-svc   → reserves stock → publishes "inventory.reserved"
3. payment-svc     → charges card  → publishes "payment.completed"
4. order-service   → confirms order

On failure at step 3:
   payment-svc → publishes "payment.failed"
   inventory-svc → receives it → releases stock → publishes "inventory.released"
```

### Pattern 3: CQRS (Command Query Responsibility Segregation)

```
Write path: API → Kafka [commands] → Command Handler → DB
Read path:  API ← Read Model ← Kafka [events] ← Command Handler
```

The read model is a materialised view optimised for queries.

### Pattern 4: Dead-Letter Queue (DLQ)

Never let one bad message block the entire consumer. Route failures to a DLQ topic:

```go
func handleMessage(ctx context.Context, dlqWriter *kafka.Writer, msg kafka.Message) {
    if err := processMessage(msg); err != nil {
        // Preserve original message + attach error metadata
        dlqMsg := kafka.Message{
            Topic: "orders.dlq",
            Key:   msg.Key,
            Value: msg.Value,
            Headers: append(msg.Headers,
                kafka.Header{Key: "error",          Value: []byte(err.Error())},
                kafka.Header{Key: "original-topic", Value: []byte(msg.Topic)},
                kafka.Header{Key: "failed-at",      Value: []byte(time.Now().Format(time.RFC3339))},
            ),
        }
        _ = dlqWriter.WriteMessages(ctx, dlqMsg)
    }
}
```

Replay DLQ messages after fixing the bug:

```bash
# Re-publish DLQ messages to the original topic (using kafka-console tools)
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic orders.dlq --from-beginning \
  | docker exec -i kafka kafka-console-producer \
      --bootstrap-server localhost:9092 --topic orders
```

### Pattern 5: Fan-Out (Pub/Sub)

Multiple independent consumer groups each receive a full copy of every message:

```bash
KAFKA_GROUP_ID=order-processor  go run ./consumer &
KAFKA_GROUP_ID=analytics        go run ./consumer &
KAFKA_GROUP_ID=notifications    go run ./consumer &
```

```
Topic "orders"
  ├── Group "order-processor"  offset: 150   (processed 150 messages)
  ├── Group "analytics"        offset: 148   (2 messages behind)
  └── Group "notifications"    offset: 150
```

Each group progresses at its own pace.

---

## 8. Best Practices

### Topic Design

```
Naming convention:  {domain}.{entity}.{event}
Examples:
  orders.order.created
  orders.order.cancelled
  inventory.stock.reserved
  payments.payment.completed
```

| Setting | Dev | Production |
|---|---|---|
| `NumPartitions` | 3 | `peak_consumers × 2` (set high — can only increase later) |
| `ReplicationFactor` | 1 | ≥ 3 |
| `retention.ms` | 7 days | Based on replay requirements |
| `auto.create.topics.enable` | true | **false** — create explicitly |

### Producers

- Always set a **message key** when ordering matters
- Use `context.WithTimeout` — never block indefinitely
- Use `RequireAll` for financial/critical data (`RequireOne` for high-throughput logs)
- Implement **exponential backoff** for retries

### Consumers

- Use **manual commit** (`FetchMessage` + `CommitMessages`) for at-least-once guarantee
- Make consumers **idempotent** — the same message may arrive twice after a crash
- Monitor **consumer group lag** — growing lag means the consumer is falling behind
- Route unprocessable messages to a **DLQ** rather than blocking

### Security (Production Checklist)

```go
// TLS + SASL-SCRAM authentication
import (
    "crypto/tls"
    "github.com/segmentio/kafka-go/sasl/scram"
)

dialer := &kafka.Dialer{
    TLS: &tls.Config{
        InsecureSkipVerify: false, // always false in production
    },
    SASLMechanism: scram.Mechanism{
        Algorithm: scram.SHA512,
        Username:  os.Getenv("KAFKA_USERNAME"),
        Password:  os.Getenv("KAFKA_PASSWORD"),
    },
}

w := &kafka.Writer{
    Addr:   kafka.TCP(brokerAddr),
    Topic:  topic,
    Dialer: dialer,
}
```

| Control | What to configure |
|---|---|
| Encryption in transit | TLS on all listeners |
| Authentication | SASL/SCRAM-SHA-512 or Kerberos |
| Authorization | Kafka ACLs per topic per service account |
| Secrets | Environment variables / Vault — never hardcode |

---

## 9. Useful CLI Commands

All commands run inside the Kafka container:

```bash
# List all topics
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# Describe a topic (partitions, replicas, leader)
docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
  --describe --topic orders

# Create a topic manually
docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --topic test-topic --partitions 3 --replication-factor 1

# Delete a topic
docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
  --delete --topic test-topic

# Produce a test message from the CLI
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 --topic orders

# Consume all messages from the beginning
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic orders --from-beginning

# Show consumer group lag
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group order-processor-group --describe

# Reset consumer group offset (replay from beginning)
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group order-processor-group --topic orders \
  --reset-offsets --to-earliest --execute
```

---

## 10. Troubleshooting

### Consumer receives no messages

```bash
# 1. Check the group's committed offset
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group order-processor-group --describe

# 2. If LAG shows 0 but CURRENT-OFFSET = LOG-END-OFFSET, the group has
#    already consumed all messages. Reset to re-read from the start:
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group order-processor-group --topic orders \
  --reset-offsets --to-earliest --execute
```

### `dial tcp localhost:9092: connection refused`

- Run `docker compose ps` — Kafka may still be starting (health check takes ~30s)
- Check `KAFKA_ADVERTISED_LISTENERS` includes `PLAINTEXT_HOST://localhost:9092`
- Run `docker compose logs kafka` to see broker errors

### Consumer group keeps rebalancing

- A consumer crashing repeatedly triggers continuous rebalancing
- Check consumer logs for panics / fatal errors
- Increase `session.timeout.ms` if your `processOrder` is slow (> 10s)

### Messages are being processed twice

- This is expected with at-least-once delivery
- Make `processOrder` idempotent: use a unique order ID as a database upsert key
- Or use Kafka transactions for exactly-once (complex)

### Port 8080 already in use (Kafka UI)

```yaml
# Change the host port in docker-compose.yml
kafka-ui:
  ports:
    - "8888:8080"   # use 8888 on the host instead
```

---

## Technology Reference

| Tool | Purpose | URL |
|---|---|---|
| Apache Kafka | Event streaming platform | https://kafka.apache.org |
| Confluent Kafka image | Production-grade Docker image | https://hub.docker.com/r/confluentinc/cp-kafka |
| segmentio/kafka-go | Pure Go Kafka client | https://github.com/segmentio/kafka-go |
| Kafka UI (provectuslabs) | Web UI for topics & groups | http://localhost:8080 |
| Schema Registry | Schema evolution & enforcement | http://localhost:8081 |
| Kafka Exporter | Prometheus metrics | http://localhost:9308/metrics |
| Debezium | Change Data Capture (CDC) | https://debezium.io |
| Kafka Connect | Pre-built source/sink connectors | https://kafka.apache.org/documentation/#connect |
