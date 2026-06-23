import asyncio
import json
import logging
from datetime import datetime

import asyncpg
from confluent_kafka import Consumer, KafkaError, Producer
from pydantic import ValidationError
from tenacity import retry, stop_after_attempt, wait_exponential

from app.config import settings
from app.db import is_event_processed, mark_event_processed
from app.dlq import DLQRouter
from app.metrics import (
    dlq_messages_counter,
    messages_processed_counter,
    processing_duration_histogram,
    update_lag,
)
from app.models import OrderEvent

logger = logging.getLogger(__name__)


class MaxRetriesExceeded(Exception):
    pass


class OrderConsumer:
    def __init__(self, db_pool: asyncpg.Pool) -> None:
        self._consumer = Consumer(
            {
                "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
                "group.id": settings.KAFKA_GROUP_ID,
                "auto.offset.reset": settings.KAFKA_AUTO_OFFSET_RESET,
                "enable.auto.commit": False,
                "max.poll.interval.ms": 300000,
            }
        )
        self._dlq_producer = Producer(
            {"bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS}
        )
        self.db_pool = db_pool
        self.dlq_router = DLQRouter(self._dlq_producer, settings.KAFKA_DLQ_TOPIC)
        self.retry_counts: dict[str, int] = {}
        self._running = False

    async def run(self) -> None:
        self._consumer.subscribe([settings.KAFKA_TOPIC])
        self._running = True
        logger.info("Consumer subscribed to topic=%s group=%s", settings.KAFKA_TOPIC, settings.KAFKA_GROUP_ID)

        while self._running:
            msg = self._consumer.poll(timeout=1.0)

            if msg is None:
                update_lag(self._consumer, [settings.KAFKA_TOPIC])
                await asyncio.sleep(0)
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Kafka consumer error: %s", msg.error())
                continue

            message_key = f"{msg.topic()}-{msg.partition()}-{msg.offset()}"

            try:
                with processing_duration_histogram.labels(topic=msg.topic()).time():
                    await self._process_with_retry(msg)
                self._consumer.commit(message=msg, asynchronous=False)
                self.retry_counts.pop(message_key, None)
            except MaxRetriesExceeded as exc:
                self.dlq_router.route_to_dlq(msg, exc.__cause__ or exc, settings.MAX_RETRIES)
                self._consumer.commit(message=msg, asynchronous=False)
                messages_processed_counter.labels(status="dlq_routed").inc()
                dlq_messages_counter.labels(reason=type(exc.__cause__ or exc).__name__).inc()
                self.retry_counts.pop(message_key, None)

    async def _process_with_retry(self, msg) -> None:
        @retry(
            stop=stop_after_attempt(settings.MAX_RETRIES),
            wait=wait_exponential(multiplier=settings.RETRY_BASE_DELAY, min=1, max=8),
            reraise=True,
        )
        async def _attempt() -> None:
            await self._process_message(msg)

        try:
            await _attempt()
        except Exception as exc:
            raise MaxRetriesExceeded(str(exc)) from exc

    async def _process_message(self, msg) -> None:
        raw = json.loads(msg.value())
        try:
            event = OrderEvent.model_validate(raw)
        except ValidationError as exc:
            logger.error("Failed to validate event payload: %s", exc)
            raise

        if await is_event_processed(self.db_pool, event.event_id):
            logger.info("Event %s already processed, skipping (duplicate)", event.event_id)
            messages_processed_counter.labels(status="duplicate").inc()
            return

        try:
            self.process_order(event)
        except Exception:
            messages_processed_counter.labels(status="failed").inc()
            raise

        await mark_event_processed(
            self.db_pool,
            event.event_id,
            event.order_id,
            datetime.utcnow(),
            settings.KAFKA_GROUP_ID,
        )
        messages_processed_counter.labels(status="success").inc()

    def process_order(self, event: OrderEvent) -> None:
        logger.info("Processing order %s with %s items", event.order_id, len(event.items))

        if event.metadata.get("simulate_failure") == "true":
            raise ValueError("Simulated failure")

        logger.info(
            "Successfully processed order %s, total_amount=%s",
            event.order_id,
            event.total_amount,
        )

    def shutdown(self) -> None:
        self._running = False
        self._consumer.close()
        self._dlq_producer.flush()
        logger.info("Consumer shut down cleanly")
