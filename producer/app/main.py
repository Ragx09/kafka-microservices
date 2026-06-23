import logging
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from app.config import settings
from app.kafka_producer import KafkaProducerClient, KafkaPublishError
from app.models import OrderEvent, OrderRequest

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

producer_client: KafkaProducerClient | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer_client
    producer_client = KafkaProducerClient()
    logger.info("Kafka producer client initialized")
    yield
    producer_client.flush()
    producer_client.close()
    logger.info("Kafka producer client closed")


app = FastAPI(title=settings.SERVICE_NAME, lifespan=lifespan)


@app.middleware("http")
async def log_requests(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    duration_ms = (time.perf_counter() - start) * 1000
    logger.info("%s %s completed in %.2fms", request.method, request.url.path, duration_ms)
    return response


@app.exception_handler(KafkaPublishError)
async def kafka_publish_error_handler(request: Request, exc: KafkaPublishError):
    return JSONResponse(status_code=503, content={"detail": str(exc)})


@app.post("/orders")
async def create_order(order: OrderRequest):
    event = OrderEvent(
        order_id=order.order_id,
        customer_id=order.customer_id,
        items=order.items,
        status=order.status,
        metadata=order.metadata,
    )
    producer_client.publish(event)
    return {"event_id": event.event_id, "status": "published"}


@app.get("/health")
async def health():
    return {"status": "ok", "service": settings.SERVICE_NAME}
