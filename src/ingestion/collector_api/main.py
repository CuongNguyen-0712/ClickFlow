"""C2 collector: whole-batch validation, acknowledged Kafka delivery and metrics."""
import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from decimal import Decimal, DecimalException

from aiokafka import AIOKafkaProducer
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Histogram, generate_latest
from pydantic import ValidationError

from src.common.config import load
from src.ingestion.collector_api.models import Event

log = logging.getLogger(__name__)
MAX_BODY_BYTES = 8 * 1024 * 1024


def _reject_nonfinite(value):
    raise ValueError(f"Nonfinite JSON number: {value}")


def _excessive_nesting(item):
    """Keep batch-level parse errors consistent across Python recursion limits."""
    pending = [(item, 2)]
    while pending:
        value, depth = pending.pop()
        if isinstance(value, (list, dict)):
            if depth > 1000:
                return True
            children = value.values() if isinstance(value, dict) else value
            pending.extend((child, depth + 1) for child in children if isinstance(child, (list, dict)))
    return False


def create_app(config=None, *, producer_factory=None):
    config = load() if config is None else config
    collector = config["collector"]
    max_batch = collector["max_batch"]
    if type(max_batch) is not int or not 1 <= max_batch <= 500:
        raise ValueError("collector.max_batch must be an integer between 1 and 500")
    timeout = float(collector.get("delivery_timeout_seconds", 30))
    if not 0 < timeout < float("inf"):
        raise ValueError("collector delivery timeout must be finite and positive")
    factory = AIOKafkaProducer if producer_factory is None else producer_factory
    registry = CollectorRegistry()
    delivered = Counter("collector_events_delivered", "Events acknowledged by Kafka", registry=registry)
    requests = Counter("collector_requests", "Event batches by response status", ["status"], registry=registry)
    latency = Histogram("collector_batch_delivery_seconds", "Time until batch delivery completes or fails", registry=registry)
    lock = asyncio.Lock()

    async def stop_producer(producer):
        try:
            async with asyncio.timeout(5):
                await producer.stop()
        except Exception:
            log.warning("Kafka producer shutdown did not complete", exc_info=True)

    @asynccontextmanager
    async def lifespan(app):
        yield
        if app.state.producer is not None:
            await stop_producer(app.state.producer)

    app = FastAPI(title="Collector API", lifespan=lifespan)
    app.state.registry = registry
    app.state.producer = None

    async def get_producer():
        async with lock:
            if app.state.producer is None:
                producer_settings = config["producer"]
                producer = factory(
                    bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", config["kafka"]["bootstrap_servers"]),
                    client_id="clickflow-collector", enable_idempotence=True, acks="all",
                    compression_type="lz4", linger_ms=producer_settings.get("linger.ms", 20),
                    max_batch_size=producer_settings.get("batch.size", 262144),
                )
                try:
                    async with asyncio.timeout(min(5, timeout)):
                        await producer.start()
                except BaseException:
                    await stop_producer(producer)
                    raise
                app.state.producer = producer
            return app.state.producer

    def invalid(errors):
        requests.labels("400").inc()
        return JSONResponse(status_code=400, content={"errors": errors})

    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.get("/metrics")
    def metrics():
        return Response(generate_latest(registry), headers={"Content-Type": CONTENT_TYPE_LATEST})

    @app.post("/events", status_code=202)
    async def events(request: Request):
        body = bytearray()
        async for chunk in request.stream():
            if len(body) + len(chunk) > MAX_BODY_BYTES:
                return invalid([{"index": -1, "message": "Request body exceeds 8 MiB"}])
            body.extend(chunk)
        try:
            batch = json.loads(body.decode("utf-8"), parse_float=Decimal, parse_constant=_reject_nonfinite)
        except (ValueError, UnicodeDecodeError, RecursionError, DecimalException):
            return invalid([{"index": -1, "message": "Body must be valid UTF-8 JSON"}])
        if not isinstance(batch, list) or not 1 <= len(batch) <= max_batch:
            return invalid([{"index": -1, "message": f"Expected an array of 1 to {max_batch} events"}])
        errors, validated = [], []
        for index, item in enumerate(batch):
            try:
                validated.append(Event.model_validate(item))
            except ValidationError as exc:
                if _excessive_nesting(item):
                    return invalid([{"index": -1, "message": "JSON nesting exceeds 1000 levels"}])
                errors.extend({"index": index, "field": ".".join(map(str, error["loc"])),
                               "message": error["msg"]} for error in exc.errors())
        if errors:
            return invalid(errors)

        def record_acknowledgement(future):
            if not future.cancelled() and future.exception() is None:
                delivered.inc()

        async def publish():
            producer = await get_producer()
            acknowledgements = []
            for event in validated:
                value = json.dumps(event.model_dump(), ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
                acknowledgement = await producer.send(config["kafka"]["topic"], value=value,
                                                      key=str(event.user_id).encode("utf-8"))
                if acknowledgement.done():
                    record_acknowledgement(acknowledgement)
                else:
                    acknowledgement.add_done_callback(record_acknowledgement)
                acknowledgements.append(acknowledgement)
            results = await asyncio.gather(*acknowledgements, return_exceptions=True)
            if any(isinstance(result, BaseException) for result in results):
                raise RuntimeError("Kafka rejected one or more events")

        started = time.monotonic()
        try:
            async with asyncio.timeout(timeout):
                await publish()
        except Exception:
            requests.labels("503").inc()
            log.warning("Kafka batch delivery failed or timed out", exc_info=True)
            return JSONResponse(status_code=503, content={"detail": "Kafka delivery unavailable; delivery may be partial or unknown. Retry with stable event_id values."})
        finally:
            latency.observe(time.monotonic() - started)
        requests.labels("202").inc()
        return {"accepted": len(validated)}

    return app


app = create_app()
