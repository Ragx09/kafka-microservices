import logging

from confluent_kafka import Producer

from app.config import settings
from app.models import OrderEvent

logger = logging.getLogger(__name__)


class KafkaPublishError(Exception):
    pass


class KafkaProducerClient:
    def __init__(self) -> None:
        self._producer = Producer(
            {
                "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
                "enable.idempotence": True,
                "acks": "all",
                "retries": 5,
            }
        )

    def _delivery_callback(self, err, msg) -> None:
        if err is not None:
            logger.error("Delivery failed for key=%s: %s", msg.key(), err)
        else:
            logger.info(
                "Delivered message to %s [partition %s] at offset %s",
                msg.topic(),
                msg.partition(),
                msg.offset(),
            )

    def publish(self, event: OrderEvent) -> None:
        try:
            self._producer.produce(
                settings.KAFKA_TOPIC,
                key=event.event_id.encode("utf-8"),
                value=event.model_dump_json().encode("utf-8"),
                headers=[("event_type", b"order"), ("service", b"producer")],
                callback=self._delivery_callback,
            )
            self._producer.poll(0)
        except BufferError as exc:
            raise KafkaPublishError(f"Producer queue full: {exc}") from exc
        except Exception as exc:
            raise KafkaPublishError(f"Failed to publish event {event.event_id}: {exc}") from exc

    def flush(self, timeout: float = 10.0) -> None:
        self._producer.flush(timeout)

    def close(self) -> None:
        self.flush()
