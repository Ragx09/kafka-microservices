import logging

from prometheus_client import Counter, Gauge, Histogram, start_http_server

logger = logging.getLogger(__name__)

consumer_lag_gauge = Gauge(
    "kafka_consumer_lag", "Consumer group lag", ["topic", "partition"]
)
messages_processed_counter = Counter(
    "messages_processed_total", "Messages processed", ["status"]
)
processing_duration_histogram = Histogram(
    "message_processing_seconds", "Processing time", ["topic"]
)
dlq_messages_counter = Counter(
    "dlq_messages_total", "Messages sent to DLQ", ["reason"]
)


def start_metrics_server(port: int) -> None:
    start_http_server(port)
    logger.info("Prometheus metrics server started on port %s", port)


def update_lag(consumer, topics: list[str]) -> None:
    try:
        assignment = consumer.assignment()
        if not assignment:
            return
        for tp in assignment:
            committed = consumer.committed([tp])[0]
            low, high = consumer.get_watermark_offsets(tp, cached=True)
            committed_offset = committed.offset if committed.offset >= 0 else low
            lag = max(high - committed_offset, 0)
            consumer_lag_gauge.labels(topic=tp.topic, partition=str(tp.partition)).set(lag)
    except Exception as exc:
        logger.warning("Failed to update consumer lag metrics: %s", exc)
