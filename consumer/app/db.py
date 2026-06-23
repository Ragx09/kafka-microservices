import logging
from datetime import datetime

import asyncpg

logger = logging.getLogger(__name__)

_MIGRATION_SQL = """
CREATE TABLE IF NOT EXISTS processed_events (
    event_id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    consumer_group TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_processed_events_order_id ON processed_events(order_id);
"""


async def init_db_pool(dsn: str) -> asyncpg.Pool:
    pool = await asyncpg.create_pool(dsn=dsn)
    async with pool.acquire() as conn:
        await conn.execute(_MIGRATION_SQL)
    logger.info("Database pool initialized and migrations applied")
    return pool


async def close_db_pool(pool: asyncpg.Pool) -> None:
    await pool.close()


async def is_event_processed(pool: asyncpg.Pool, event_id: str) -> bool:
    async with pool.acquire() as conn:
        row = await conn.fetchval(
            "SELECT EXISTS(SELECT 1 FROM processed_events WHERE event_id = $1)", event_id
        )
        return bool(row)


async def mark_event_processed(
    pool: asyncpg.Pool,
    event_id: str,
    order_id: str,
    processed_at: datetime,
    consumer_group: str = "order-processor-group",
) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO processed_events (event_id, order_id, processed_at, consumer_group)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (event_id) DO NOTHING
            """,
            event_id,
            order_id,
            processed_at,
            consumer_group,
        )
