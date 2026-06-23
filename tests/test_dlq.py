import asyncio
import base64
import json

import pytest
from confluent_kafka import Consumer

from app.config import settings as consumer_settings
from app.metrics import dlq_messages_counter
from app.models import OrderItem


@pytest.mark.usefixtures("producer_client", "consumer", "db_pool")
async def test_dlq_routing_after_max_retries(producer_client, consumer, db_pool, kafka_container):
    try:
        from producer.app.models import OrderEvent as ProducerOrderEvent  # type: ignore
    except ImportError:
        from app.models import OrderEvent as ProducerOrderEvent

    event = ProducerOrderEvent(
        order_id="order-fail",
        customer_id="cust-fail",
        items=[OrderItem(sku="sku-fail", quantity=1, unit_price=1.0)],
        status="pending",
        metadata={"simulate_failure": "true"},
    )
    producer_client.publish(event)
    producer_client.flush()

    dlq_consumer = Consumer(
        {
            "bootstrap.servers": kafka_container,
            "group.id": "dlq-test-group",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    dlq_consumer.subscribe([consumer_settings.KAFKA_DLQ_TOPIC])

    consume_task = asyncio.create_task(consumer.run())

    dlq_message = None
    try:
        for _ in range(100):
            msg = dlq_consumer.poll(timeout=1.0)
            if msg is not None and not msg.error():
                dlq_message = msg
                break
    finally:
        consumer.shutdown()
        consume_task.cancel()
        try:
            await consume_task
        except (asyncio.CancelledError, Exception):
            pass
        dlq_consumer.close()

    assert dlq_message is not None
    envelope = json.loads(dlq_message.value())
    assert envelope["error_type"] == "ValueError"
    assert envelope["retry_count"] == consumer_settings.MAX_RETRIES
    assert base64.b64decode(envelope["original_value"])
    assert dlq_messages_counter.labels(reason="ValueError")._value.get() >= 1
