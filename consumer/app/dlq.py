import base64
import json
import logging
from datetime import datetime

from confluent_kafka import Producer

logger = logging.getLogger(__name__)


class DLQRouter:
    def __init__(self, producer: Producer, dlq_topic: str) -> None:
        self._producer = producer
        self._dlq_topic = dlq_topic

    def route_to_dlq(self, original_message, error: Exception, retry_count: int) -> None:
        headers = original_message.headers() or []
        envelope = {
            "original_topic": original_message.topic(),
            "original_partition": original_message.partition(),
            "original_offset": original_message.offset(),
            "original_key": (
                original_message.key().decode("utf-8") if original_message.key() else None
            ),
            "original_value": base64.b64encode(original_message.value() or b"").decode("ascii"),
            "error_type": type(error).__name__,
            "error_message": str(error),
            "retry_count": retry_count,
            "failed_at": datetime.utcnow().isoformat(),
            "headers": [[k, v.decode("utf-8", errors="replace") if isinstance(v, bytes) else v] for k, v in headers],
        }

        logger.error(
            "Routing message to DLQ: topic=%s partition=%s offset=%s error_type=%s error=%s retry_count=%s",
            envelope["original_topic"],
            envelope["original_partition"],
            envelope["original_offset"],
            envelope["error_type"],
            envelope["error_message"],
            retry_count,
        )

        self._producer.produce(
            self._dlq_topic,
            value=json.dumps(envelope).encode("utf-8"),
        )
        self._producer.poll(0)
