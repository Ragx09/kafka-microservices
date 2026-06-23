import asyncio

import pytest

from app.metrics import messages_processed_counter
from app.models import OrderItem


@pytest.mark.usefixtures("producer_client", "consumer", "db_pool")
async def test_duplicate_event_not_reprocessed(producer_client, consumer, db_pool):
    try:
        from producer.app.models import OrderEvent as ProducerOrderEvent  # type: ignore
    except ImportError:
        from app.models import OrderEvent as ProducerOrderEvent

    event = ProducerOrderEvent(
        order_id="order-dup",
        customer_id="cust-dup",
        items=[OrderItem(sku="sku-dup", quantity=1, unit_price=5.0)],
        status="pending",
    )

    producer_client.publish(event)
    producer_client.publish(event)
    producer_client.flush()

    consume_task = asyncio.create_task(consumer.run())
    await asyncio.sleep(5)
    consumer.shutdown()
    consume_task.cancel()
    try:
        await consume_task
    except (asyncio.CancelledError, Exception):
        pass

    async with db_pool.acquire() as conn:
        count = await conn.fetchval(
            "SELECT COUNT(*) FROM processed_events WHERE event_id = $1", event.event_id
        )

    assert count == 1
    assert messages_processed_counter.labels(status="duplicate")._value.get() >= 1
