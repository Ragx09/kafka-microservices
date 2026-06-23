import asyncio
import logging
import signal

from app.config import settings
from app.db import close_db_pool, init_db_pool
from app.kafka_consumer import OrderConsumer
from app.metrics import start_metrics_server

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def main() -> None:
    db_pool = await init_db_pool(settings.DATABASE_URL)
    start_metrics_server(settings.PROMETHEUS_PORT)

    consumer = OrderConsumer(db_pool)

    loop = asyncio.get_running_loop()

    def _handle_signal() -> None:
        logger.info("Received shutdown signal")
        consumer.shutdown()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _handle_signal)
        except (NotImplementedError, AttributeError):
            signal.signal(sig, lambda *_: _handle_signal())

    try:
        await consumer.run()
    finally:
        await close_db_pool(db_pool)


if __name__ == "__main__":
    asyncio.run(main())
