"""Finite, isolated Kafka experiments. No production topic is modified or deleted."""
import csv
import hashlib
import json
import math
import time
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path

from src.common.schemas import EVENT_TYPES, SOURCE_COLUMNS


def finite_timeout(value):
    if not math.isfinite(value) or value <= 0:
        raise ValueError("timeout must be finite and positive")
    return value


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def id_digest(ids):
    return hashlib.sha256("\n".join(sorted(ids)).encode()).hexdigest()


def write_json(path, payload):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
                         encoding="utf-8")
    temporary.replace(path)


def load_sample(path, day, limit):
    """Use CSV-record position in the benchmark source, preserving repeated source rows."""
    date.fromisoformat(day)
    if not 1 <= limit <= 1_000_000:
        raise ValueError("limit must be between 1 and 1000000")
    path = Path(path)
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    events = []
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        if reader.fieldnames != [name for name, _ in SOURCE_COLUMNS]:
            raise ValueError("CSV columns must match C1")
        for index, row in enumerate(reader):
            if index >= 10_000_000:
                raise ValueError("Sample scan exceeded 10000000 records")
            if row["event_time"][:10] != day:
                continue
            moment = datetime.fromisoformat(row["event_time"].replace(" UTC", "+00:00"))
            if moment.tzinfo is None:
                raise ValueError("event_time must include UTC timezone")
            event = dict(row)
            event["event_time"] = moment.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
            for name in ("product_id", "category_id", "user_id"):
                event[name] = int(row[name])
            event["price"] = float(row["price"])
            if not math.isfinite(event["price"]) or event["price"] < 0:
                raise ValueError("price must be finite and non-negative")
            if event["event_type"] not in EVENT_TYPES:
                raise ValueError("Invalid event_type")
            for name in ("category_code", "brand", "user_session"):
                event[name] = row[name] or None
            identity = json.dumps(row, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
            event["event_id"] = hashlib.blake2b(
                f"{path.name}:{index}:".encode() + identity.encode(), digest_size=16).hexdigest()
            event["source_file"] = path.name
            event["produced_at"] = event["event_time"]
            events.append(event)
            if len(events) == limit:
                break
    if len(events) != limit:
        raise ValueError(f"Need {limit} records from {day}, got {len(events)}")
    return events, {"scope": "finite_sample", "source": path.name, "day": day, "rows": limit,
                    "sha256": digest.hexdigest(), "event_ids_sha256": id_digest(e["event_id"] for e in events)}


def producer_config(pipeline, compression, acks):
    if compression not in ("none", "lz4", "zstd") or str(acks) not in ("1", "all"):
        raise ValueError("Unsupported compression or acks")
    return {**pipeline["producer"], "bootstrap.servers": pipeline["kafka"]["bootstrap_servers"],
            "compression.type": compression, "acks": str(acks),
            "enable.idempotence": str(acks) == "all", "message.timeout.ms": 60000,
            "partitioner": pipeline["producer"].get("partitioner", "murmur2_random")}


def isolated_topic(experiment, run_id, partitions, repetition):
    return f"clickflow.bench.{experiment}.{run_id}.p{partitions}.r{repetition}"



def create_topic(bootstrap, topic, partitions, *, timeout=60):
    finite_timeout(timeout)
    from confluent_kafka.admin import AdminClient, NewTopic
    from src.ingestion.topic_readiness import wait_for_brokers

    if not topic.startswith("clickflow.bench.") or not 1 <= partitions <= 12:
        raise ValueError("Experiments require a new isolated clickflow.bench.* topic, 1..12 partitions")
    deadline = time.perf_counter() + timeout
    admin = AdminClient({"bootstrap.servers": bootstrap})
    created = admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=3,
        config={"min.insync.replicas": "2", "retention.ms": "3600000",
                "retention.bytes": "1073741824"})], request_timeout=timeout)
    created[topic].result(timeout=max(.001, deadline - time.perf_counter()))
    while time.perf_counter() < deadline:
        metadata = admin.list_topics(topic, timeout=min(10, max(.001, deadline - time.perf_counter())))
        detail = metadata.topics.get(topic)
        if detail and not detail.error and len(detail.partitions) == partitions:
            if all(p.leader >= 0 and len(p.isrs) >= 2 for p in detail.partitions.values()):
                remaining = deadline - time.perf_counter()
                if remaining <= 0:
                    raise TimeoutError("Topic readiness deadline expired")
                proof = wait_for_brokers(metadata.brokers, topic, partitions, timeout=remaining)
                if time.perf_counter() >= deadline:
                    raise TimeoutError("Topic readiness deadline expired")
                return proof
        time.sleep(0.5)
    raise TimeoutError(f"Topic leaders/ISR did not become ready: {topic}")



def _refresh_created_topic(producer, topic, deadline, expected_partitions):
    """Refresh this Producer's cache, not a different AdminClient's cache."""
    from confluent_kafka import KafkaException
    from src.ingestion.topic_readiness import is_unknown_topic_metadata

    queries = 0
    while True:
        remaining = deadline - time.perf_counter()
        if remaining <= 0:
            raise TimeoutError("Fresh Kafka topic metadata remained unavailable")
        ready = False
        queries += 1
        try:
            metadata = producer.list_topics(topic=topic, timeout=min(5, remaining))
        except KafkaException as error:
            if not is_unknown_topic_metadata(error.args[0] if error.args else None):
                raise
        else:
            detail = metadata.topics.get(topic)
            if detail is not None:
                errors = [detail.error, *(part.error for part in detail.partitions.values())]
                for error in errors:
                    if error is not None and not is_unknown_topic_metadata(error):
                        raise KafkaException(error)
                ready = (all(error is None for error in errors) and bool(detail.partitions)
                         and all(part.leader >= 0 for part in detail.partitions.values())
                         and (expected_partitions is None or len(detail.partitions) == expected_partitions))
        remaining = deadline - time.perf_counter()
        if remaining <= 0:
            raise TimeoutError("Fresh Kafka topic metadata remained unavailable")
        if ready:
            return queries
        producer.poll(min(.1, remaining))


def publish(events, topic, config, *, timeout=300, rate=0, before_send=None, on_ack=None,
            producer_factory=None, expected_partitions=None):
    finite_timeout(timeout)
    if not math.isfinite(rate) or rate < 0:
        raise ValueError("rate must be finite and non-negative")
    from confluent_kafka import KafkaError, KafkaException, Producer
    from src.ingestion.topic_readiness import is_unknown_topic_metadata

    if expected_partitions is not None and not 1 <= expected_partitions <= 12:
        raise ValueError("Expected partition count must be 1..12")
    if not events:
        raise ValueError("No events to publish")
    producer = (producer_factory or Producer)(config)
    started = time.perf_counter()
    acknowledged, errors, latencies = [], [], []
    total_bytes = 0
    metadata_queries = rejected_unknown_retries = 0
    fresh_topic = topic.startswith("clickflow.bench.")
    if fresh_topic:
        metadata_queries += _refresh_created_topic(
            producer, topic, min(started + timeout, started + 30), expected_partitions)

    def delivered(error, message, event_id, submitted):
        if error is not None:
            errors.append(str(error))
        else:
            acknowledged.append(event_id)
            if on_ack:
                on_ack(event_id, time.perf_counter() - started)
            latencies.append((time.perf_counter() - submitted) * 1000)

    for index, event in enumerate(events):
        if before_send:
            before_send(index, len(acknowledged))
        if rate:
            delay = started + index / rate - time.perf_counter()
            if delay > 0:
                remaining = started + timeout - time.perf_counter()
                if delay >= remaining:
                    raise TimeoutError("Next paced event cannot fit before the experiment deadline")
                time.sleep(delay)
        if time.perf_counter() - started >= timeout:
            raise TimeoutError("Producer experiment exceeded timeout")
        payload = json.dumps({**event, "produced_at": utc_now()}, ensure_ascii=False,
                             separators=(",", ":"), allow_nan=False).encode("utf-8")
        submitted = time.perf_counter()
        callback = lambda err, msg, eid=event["event_id"], at=submitted: delivered(err, msg, eid, at)
        queue_deadline = min(started + timeout, submitted + 30)
        while True:
            if time.perf_counter() >= min(started + timeout, queue_deadline):
                raise TimeoutError("Producer experiment/queue deadline expired")
            try:
                producer.produce(topic, value=payload, key=str(event["user_id"]).encode(),
                                 on_delivery=callback)
                break
            except BufferError:
                if time.perf_counter() >= queue_deadline:
                    raise TimeoutError("Producer queue remained full")
                producer.poll(min(.1, max(0, queue_deadline - time.perf_counter())))
            except KafkaException as error:
                reason = error.args[0] if error.args else None
                if (not fresh_topic or not is_unknown_topic_metadata(reason)
                        or reason.code() != KafkaError._UNKNOWN_TOPIC):
                    raise
                # The C enqueue call rejected this message; a delivery callback
                # error is not caught here and is never re-enqueued.
                rejected_unknown_retries += 1
                metadata_queries += _refresh_created_topic(
                    producer, topic, queue_deadline, expected_partitions)
                remaining = queue_deadline - time.perf_counter()
                if remaining <= 0:
                    raise TimeoutError("Fresh Kafka topic enqueue deadline expired")
                producer.poll(min(.1, remaining))
        total_bytes += len(payload)
        producer.poll(0)
    pending = producer.flush(max(0, min(60, started + timeout - time.perf_counter())))
    if time.perf_counter() >= started + timeout:
        raise TimeoutError("Producer experiment exceeded timeout during send/flush")
    if pending or errors or len(acknowledged) != len(events):
        raise RuntimeError(f"Delivery incomplete: pending={pending}, errors={len(errors)}, "
                           f"acked={len(acknowledged)}/{len(events)}; {errors[:3]}")
    elapsed = time.perf_counter() - started
    ordered = sorted(latencies)
    return {"engine": "confluent-kafka-client", "delivered": len(acknowledged),
            "producer_metadata_queries": metadata_queries,
            "enqueue_unknown_topic_retries": rejected_unknown_retries,
            "delivery_errors": len(errors), "elapsed_seconds": elapsed,
            "records_per_second": len(acknowledged) / elapsed,
            "mib_per_second": total_bytes / 1048576 / elapsed, "bytes": total_bytes,
            "latency_mean_ms": sum(latencies) / len(latencies),
            "latency_p95_ms": ordered[max(0, math.ceil(len(ordered) * .95) - 1)],
            "acknowledged_ids": acknowledged}


def reconcile(expected_ids, observed):
    expected = Counter(expected_ids)
    if len(expected) != sum(expected.values()):
        raise ValueError("Expected event_ids must be unique")
    missing = sum((expected - observed).values())
    duplicates = sum(max(0, count - 1) for count in observed.values())
    unexpected = sum(count for key, count in observed.items() if key not in expected)
    return {"expected": len(expected), "observed": sum(observed.values()), "missing": missing,
            "duplicates": duplicates, "unexpected": unexpected,
            "matched": missing == duplicates == unexpected == 0,
            "expected_ids_sha256": id_digest(expected.elements()),
            "observed_ids_sha256": id_digest(observed.elements())}


def consume_snapshot(bootstrap, topic, partitions, expected_ids, *, timeout=180):
    """Read exactly the high-watermark snapshot after flush, independent of group commits."""
    finite_timeout(timeout)
    from confluent_kafka import Consumer, TopicPartition

    deadline = time.perf_counter() + timeout
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": f"audit-{topic}",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    observed = Counter()
    try:
        bounds = {}
        for partition in range(partitions):
            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                raise TimeoutError("Kafka audit metadata deadline expired")
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=min(10, remaining))
            if low != 0:
                raise ValueError("Fresh experiment topic lost its earliest records")
            bounds[partition] = high
        consumer.assign([TopicPartition(topic, p, 0) for p in bounds])
        positions = {p: 0 for p in bounds}
        while any(positions[p] < high for p, high in bounds.items()):
            if time.perf_counter() >= deadline:
                raise TimeoutError("Kafka audit did not reach saved end offsets")
            message = consumer.poll(min(1, max(0, deadline - time.perf_counter())))
            if time.perf_counter() >= deadline:
                raise TimeoutError("Kafka audit deadline expired during poll")
            if message is None:
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            if message.offset() >= bounds[message.partition()]:
                raise RuntimeError("Unexpected concurrent writes to experiment topic")
            observed[json.loads(message.value())["event_id"]] += 1
            positions[message.partition()] = message.offset() + 1
        result = reconcile(expected_ids, observed)
        result["end_offsets"] = {str(p): value for p, value in bounds.items()}
        result["read_offsets"] = {str(p): value for p, value in positions.items()}
        return result
    finally:
        consumer.close()


def publish_application(events, topic, config, *, timeout=300, producer_factory=None):
    """Measure BIG-26's EventProducer when that PR is present in the checkout."""
    finite_timeout(timeout)
    if not events:
        raise ValueError("No events to publish")
    if producer_factory is None:
        try:
            from src.ingestion.producer import EventProducer
        except ImportError as error:
            raise RuntimeError("Application engine requires the BIG-26 EventProducer PR") from error
        producer_factory = EventProducer
    pipeline = {"kafka": {"bootstrap_servers": config["bootstrap.servers"], "topic": topic},
                "producer": {key: value for key, value in config.items() if key != "bootstrap.servers"}}
    producer = producer_factory(pipeline, queue_timeout=min(30, timeout))
    started = time.perf_counter()
    for event in events:
        if time.perf_counter() - started >= timeout:
            raise TimeoutError("Application producer experiment exceeded timeout")
        producer.queue_timeout = min(30, timeout, started + timeout - time.perf_counter())
        producer.send({**event, "produced_at": utc_now()})
        if time.perf_counter() >= started + timeout:
            raise TimeoutError("Application send crossed the experiment deadline")
    producer.flush(max(0, min(60, started + timeout - time.perf_counter())))
    elapsed = time.perf_counter() - started
    if elapsed >= timeout:
        raise TimeoutError("Application flush crossed the experiment deadline")
    stats = producer.stats()
    if stats["delivered"] != len(events) or stats["failed"]:
        raise RuntimeError("Application producer did not acknowledge the complete cohort")
    return {"engine": "EventProducer", "delivered": stats["delivered"],
            "delivery_errors": stats["failed"], "elapsed_seconds": elapsed,
            "records_per_second": stats["delivered"] / elapsed,
            "mib_per_second": stats["bytes_sent"] / 1048576 / elapsed, "bytes": stats["bytes_sent"],
            "latency_mean_ms": stats["delivery_latency_sum_s"] / stats["delivered"] * 1000,
            "latency_p95_ms": None, "acknowledged_ids": [event["event_id"] for event in events]}
