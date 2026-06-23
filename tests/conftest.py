import sys
from pathlib import Path

import pytest
from testcontainers.kafka import KafkaContainer
from testcontainers.postgres import PostgresContainer

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "producer"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "consumer"))


@pytest.fixture(scope="session")
def kafka_container():
    with KafkaContainer() as kafka:
        yield kafka.get_bootstrap_server()


@pytest.fixture(scope="session")
def postgres_container():
    with PostgresContainer("postgres:16-alpine") as postgres:
        yield postgres.get_connection_url().replace("postgresql+psycopg2", "postgresql")


@pytest.fixture
async def producer_client(kafka_container, monkeypatch):
    from app.config import settings as producer_settings
    from app.kafka_producer import KafkaProducerClient

    monkeypatch.setattr(producer_settings, "KAFKA_BOOTSTRAP_SERVERS", kafka_container)
    client = KafkaProducerClient()
    yield client
    client.flush()


@pytest.fixture
async def db_pool(postgres_container):
    from app.db import close_db_pool, init_db_pool

    pool = await init_db_pool(postgres_container)
    yield pool
    await close_db_pool(pool)


@pytest.fixture
async def consumer(kafka_container, db_pool, monkeypatch):
    from app.config import settings as consumer_settings
    from app.kafka_consumer import OrderConsumer

    monkeypatch.setattr(consumer_settings, "KAFKA_BOOTSTRAP_SERVERS", kafka_container)
    instance = OrderConsumer(db_pool)
    yield instance
    instance.shutdown()
