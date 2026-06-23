# Event-Driven Microservice System

[![CI](https://github.com/Ragx09/kafka-microservices/actions/workflows/ci.yml/badge.svg)](https://github.com/Ragx09/kafka-microservices/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Python 3.11](https://img.shields.io/badge/python-3.11-blue.svg)](https://www.python.org/downloads/release/python-3110/)
[![Kafka](https://img.shields.io/badge/Kafka-confluent--kafka-black.svg)](https://github.com/confluentinc/confluent-kafka-python)

A production-style, event-driven order-processing pipeline demonstrating idempotent producers, at-least-once consumers with manual offset commits, retry-with-backoff, dead-letter queue routing, and Prometheus observability — built with **FastAPI**, **Kafka** (confluent-kafka), **PostgreSQL**, and **Prometheus**.

## Highlights

- **Idempotent producer** — `enable.idempotence=True`, `acks=all`, keyed by a UUID `event_id` used as the downstream idempotency key.
- **Exactly-once-effect consumption** — manual offset commits + a `processed_events` table dedupe check, so retries and rebalances never double-process an order.
- **Resilient retries** — exponential backoff (`tenacity`) before falling back to a dead-letter topic (`orders.dlq`) with full error context.
- **Horizontal scaling** — two consumer replicas in the same consumer group, safe under partition rebalancing (see [`tests/test_rebalance.py`](tests/test_rebalance.py)).
- **Observability** — Prometheus metrics for consumer lag, processing latency, and success/duplicate/failed/DLQ counts.
- **Integration-tested** — `testcontainers` spins up real Kafka + Postgres for the test suite (no mocks).

```
┌─────────────────────────────────────────────────────────────────────┐
│                    EVENT-DRIVEN MICROSERVICE SYSTEM                 │
└─────────────────────────────────────────────────────────────────────┘

  HTTP Client
      │
      │ POST /orders
      ▼
┌─────────────┐     JSON + idempotency_key      ┌──────────────────┐
│  Producer   │ ──────────────────────────────► │  Kafka Topic     │
│  Service    │                                 │  "orders"        │
│  (FastAPI)  │                                 │  3 partitions    │
│  :8000      │                                 └────────┬─────────┘
└─────────────┘                                          │
                                                         │ poll()
                                              ┌──────────▼──────────┐
                                              │  Consumer Service   │
                                              │  (Group: order-     │
                                              │   processor-group)  │
                                              │  replicas: 2        │
                                              └──┬──────────┬───────┘
                                                 │          │
                              ┌──────────────────▼─┐   ┌───▼──────────────┐
                              │   PostgreSQL        │   │   After 3 retries│
                              │   processed_events  │   │   with exp backoff│
                              │   (idempotency     │   └───┬──────────────┘
                              │    check)          │       │
                              └────────────────────┘   ┌───▼──────────────┐
                                                        │  Kafka Topic     │
                              ┌────────────────────┐   │  "orders.dlq"    │
                              │   Prometheus        │   └──────────────────┘
                              │   :9090             │
                              │   (lag metrics,     │
                              │    counters)        │
                              └────────────────────┘
```

## Prerequisites

- Docker and Docker Compose
- Python 3.11+ (for local test runs)
- `librdkafka` system headers if running services outside Docker

## Quickstart

```bash
cp .env.example .env
docker-compose -f infra/docker-compose.yml up --build
```

Once the stack is healthy:

```bash
curl -X POST http://localhost:8000/orders \
  -H "Content-Type: application/json" \
  -d '{
        "order_id": "order-123",
        "customer_id": "cust-1",
        "items": [{"sku": "sku-1", "quantity": 2, "unit_price": 9.99}]
      }'
```

Check producer health: `curl http://localhost:8000/health`

View consumer metrics: `curl http://localhost:8001/metrics`

View Prometheus UI: http://localhost:9090

## Event Flow

1. Client sends `POST /orders` with an `OrderRequest` payload.
2. Producer assigns `event_id` (idempotency key) and `created_at`, builds an `OrderEvent`, and publishes it to the `orders` topic (idempotent producer, `acks=all`).
3. Consumer instances (in `order-processor-group`) poll the topic, manually committing offsets only after successful processing.
4. Before processing, the consumer checks `processed_events` in PostgreSQL by `event_id` to skip duplicates.
5. Business logic runs in `process_order`; failures are retried up to `MAX_RETRIES` with exponential backoff (tenacity).
6. If retries are exhausted, the original message is wrapped in a DLQ envelope (base64 payload + error metadata) and published to `orders.dlq`; the offset is still committed so the consumer can move on.
7. Prometheus scrapes `/metrics` on each consumer instance for lag, processed counts, processing duration, and DLQ counts.

## Running Tests

Tests use `testcontainers` to spin up real Kafka and PostgreSQL containers.

```bash
pip install -r consumer/requirements.txt -r producer/requirements.txt
pip install pytest pytest-asyncio pytest-timeout "testcontainers[kafka]" "testcontainers[postgres]"
pytest tests/ -v
```

## Prometheus Metrics Reference

| Metric | Type | Labels | Description |
|---|---|---|---|
| `kafka_consumer_lag` | Gauge | `topic`, `partition` | Lag between committed offset and high watermark |
| `messages_processed_total` | Counter | `status` (`success`, `duplicate`, `failed`, `dlq_routed`) | Count of processed messages by outcome |
| `message_processing_seconds` | Histogram | `topic` | Time spent processing a message |
| `dlq_messages_total` | Counter | `reason` (exception type) | Count of messages routed to the DLQ |

## Environment Variables

| Variable | Service | Default |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | both | `localhost:9092` |
| `KAFKA_TOPIC` | both | `orders` |
| `KAFKA_DLQ_TOPIC` | both | `orders.dlq` |
| `KAFKA_GROUP_ID` | consumer | `order-processor-group` |
| `KAFKA_AUTO_OFFSET_RESET` | consumer | `earliest` |
| `DATABASE_URL` | consumer | `postgresql://user:pass@localhost:5432/orders_db` |
| `PROMETHEUS_PORT` | consumer | `8001` |
| `MAX_RETRIES` | consumer | `3` |
| `RETRY_BASE_DELAY` | consumer | `1.0` |
| `SERVICE_NAME` | producer | `producer-service` |
| `POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_DB` | infra | see `.env.example` |
