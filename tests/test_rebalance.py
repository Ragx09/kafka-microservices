import asyncio

import pytest

from app.kafka_consumer import OrderConsumer
from app.models import OrderItem


@pytest.mark.usefixtures("producer_client", "db_pool")
async def test_consumer_restart_resumes_correctly(producer_client, db_pool, kafka_container, monkeypatch):
    from app.config import settings as consumer_settings

    monkeypatch.setattr(consumer_settings, "KAFKA_BOOTSTRAP_SERVERS", kafka_container)

    try:
        from producer.app.models import OrderEvent as ProducerOrderEvent  # type: ignore
    except ImportError:
        from app.models import OrderEvent as ProducerOrderEvent

    events = [
        ProducerOrderEvent(
            order_id=f"order-{i}",
            customer_id="cust-rebalance",
            items=[OrderItem(sku="sku-r", quantity=1, unit_price=2.0)],
            status="pending",
        )
        for i in range(10)
    ]
    for event in events:
        producer_client.publish(event)
    producer_client.flush()

    consumer_a = OrderConsumer(db_pool)
    task_a = asyncio.create_task(consumer_a.run())

    for _ in range(100):
        async with db_pool.acquire() as conn:
            count = await conn.fetchval("SELECT COUNT(*) FROM processed_events")
        if count and count >= 5:
            break
        await asyncio.sleep(0.1)

    consumer_a.shutdown()
    task_a.cancel()
    try:
        await task_a
    except (asyncio.CancelledError, Exception):
        pass

    consumer_b = OrderConsumer(db_pool)
    task_b = asyncio.create_task(consumer_b.run())

    for _ in range(100):
        async with db_pool.acquire() as conn:
            count = await conn.fetchval("SELECT COUNT(*) FROM processed_events")
        if count and count >= 10:
            break
        await asyncio.sleep(0.1)

    consumer_b.shutdown()
    task_b.cancel()
    try:
        await task_b
    except (asyncio.CancelledError, Exception):
        pass

    async with db_pool.acquire() as conn:
        total = await conn.fetchval("SELECT COUNT(*) FROM processed_events")
        distinct = await conn.fetchval("SELECT COUNT(DISTINCT event_id) FROM processed_events")

    assert total == 10
    assert distinct == 10
