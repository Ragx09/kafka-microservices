import asyncio

import pytest

from app.db import is_event_processed
from app.metrics import messages_processed_counter
from app.models import OrderItem


@pytest.mark.usefixtures("producer_client", "consumer", "db_pool")
async def test_publish_and_consume_order(producer_client, consumer, db_pool):
    from app.models import OrderEvent as ConsumerOrderEvent

    sys_path_producer_event = None
    try:
        from producer.app.models import OrderEvent as ProducerOrderEvent  # type: ignore
    except ImportError:
        ProducerOrderEvent = ConsumerOrderEvent

    event = ProducerOrderEvent(
        order_id="order-1",
        customer_id="cust-1",
        items=[OrderItem(sku="sku-1", quantity=2, unit_price=10.0)],
        status="pending",
    )
    producer_client.publish(event)
    producer_client.flush()

    consume_task = asyncio.create_task(consumer.run())
    try:
        for _ in range(100):
            if await is_event_processed(db_pool, event.event_id):
                break
            await asyncio.sleep(0.1)
    finally:
        consumer.shutdown()
        consume_task.cancel()
        try:
            await consume_task
        except (asyncio.CancelledError, Exception):
            pass

    assert await is_event_processed(db_pool, event.event_id)
    assert messages_processed_counter.labels(status="success")._value.get() >= 1
