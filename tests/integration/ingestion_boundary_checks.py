"""Live TV1/TV2 boundary check; requires BIG-26/28 and a dedicated local Kafka/Collector."""
import argparse
from collections import Counter, defaultdict
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen
import uuid


def run(args):
    from confluent_kafka import Consumer, TopicPartition
    from src.common.config import load
    from src.ingestion.producer import EventProducer

    if urlsplit(args.api_url).hostname not in ("localhost", "127.0.0.1", "::1"):
        raise ValueError("This fixture check is restricted to a local test Collector")
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        raise ValueError("timeout must be finite and positive")
    override = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
    if override and override != args.bootstrap_servers:
        raise ValueError("KAFKA_BOOTSTRAP_SERVERS conflicts with the explicit test bootstrap")
    deadline = time.monotonic() + args.timeout

    def budget(cap):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Boundary check exceeded its deadline")
        return min(cap, remaining)

    def http(path, value=None, *, raw=None):
        data = raw if raw is not None else (None if value is None else json.dumps(value, ensure_ascii=False).encode("utf-8"))
        request = Request(args.api_url.rstrip("/") + path, data=data,
                          headers={"Content-Type": "application/json"})
        try:
            response = urlopen(request, timeout=budget(10))
        except HTTPError as error:
            response = error
        with response:
            return response.code, response.read(1024 * 1024).decode("utf-8")

    def counter(text):
        found = re.search(r"^collector_events_delivered_total ([0-9.eE+\-]+)$", text, re.MULTILINE)
        if found is None:
            raise AssertionError("Collector delivery metric was not exposed")
        return float(found.group(1))

    if http("/health") != (200, '{"status":"ok"}'):
        raise AssertionError("Unexpected Collector liveness response")
    metric_before_status, metric_before = http("/metrics")
    assert metric_before_status == 200
    before_count = counter(metric_before)
    run_id = uuid.uuid4().hex
    consumer = Consumer({"bootstrap.servers": args.bootstrap_servers,
        "group.id": "boundary-check-" + run_id, "enable.auto.commit": False,
        "enable.auto.offset.store": False})
    try:
        metadata = consumer.list_topics(args.topic, timeout=budget(20)).topics[args.topic]
        if metadata.error:
            raise RuntimeError(str(metadata.error))
        partitions = sorted(metadata.partitions)

        def snapshot():
            result = {}
            for partition in partitions:
                offsets = consumer.get_watermark_offsets(TopicPartition(args.topic, partition), timeout=budget(10))
                if offsets is None:
                    raise TimeoutError("No Kafka watermark snapshot")
                result[partition] = offsets[1]
            return result

        start_offsets = snapshot()
        now = datetime.now(timezone.utc).isoformat()
        base = {"event_time": "2019-11-01T00:00:00Z", "event_type": "view", "product_id": 1,
            "category_id": 2053013553056579841, "category_code": None, "brand": "Kiểm thử giao diện",
            "price": 1.25, "user_id": 42, "user_session": None, "source_file": "2019-Nov.csv",
            "produced_at": now}
        direct = [{**base, "user_id": uid, "event_id": f"{run_id}-direct-{index}"}
                  for index, uid in enumerate((42, 1234567890123456789, 7))]
        over_http = [{**event, "event_id": event["event_id"].replace("direct", "http")} for event in direct]
        config = deepcopy(load())
        config["kafka"].update(topic=args.topic, bootstrap_servers=args.bootstrap_servers)
        producer = EventProducer(config)
        for event in direct:
            producer.send(event)
        producer.flush(budget(30))
        assert producer.delivered == len(direct) and producer.failed == 0
        status, body = http("/events", over_http)
        assert status == 202 and json.loads(body) == {"accepted": len(over_http)}
        accepted_offsets = snapshot()
        assert sum(accepted_offsets.values()) - sum(start_offsets.values()) == 6

        status, body = http("/events", [over_http[0], {**over_http[1], "price": -1}])
        errors = json.loads(body)["errors"]
        assert status == 400 and errors[0]["index"] == 1 and errors[0]["field"] == "price"
        assert snapshot() == accepted_offsets
        status, body = http("/events", [])
        assert status == 400 and json.loads(body)["errors"][0]["index"] == -1
        assert snapshot() == accepted_offsets
        nested_json = b"[" * 1100 + b"]" * 1100
        status, body = http("/events", raw=nested_json)
        errors = json.loads(body)["errors"]
        assert status == 400 and errors[0]["index"] == -1 and errors[0]["message"]
        assert snapshot() == accepted_offsets
        underflow_json = json.dumps([over_http[0], {**over_http[1], "price": 0}]).replace(
            '"price": 0', '"price": -1e-400', 1).encode("utf-8")
        status, body = http("/events", raw=underflow_json)
        errors = json.loads(body)["errors"]
        assert status == 400 and errors[0]["index"] == 1 and errors[0]["field"] == "price"
        assert snapshot() == accepted_offsets
        surrogate_json = json.dumps([over_http[0], {**over_http[1], "brand": chr(0xd800)}],
                                    ensure_ascii=True).encode("ascii")
        status, body = http("/events", raw=surrogate_json)
        errors = json.loads(body)["errors"]
        assert status == 400 and errors[0]["index"] == 1 and errors[0]["field"] == "brand"
        assert snapshot() == accepted_offsets

        consumer.assign([TopicPartition(args.topic, p, start_offsets[p]) for p in partitions])
        position = dict(start_offsets)
        expected = {event["event_id"]: event for event in direct + over_http}
        observed = Counter()
        user_partitions = defaultdict(set)
        records = []
        while any(position[p] < accepted_offsets[p] for p in partitions):
            message = consumer.poll(budget(1))
            if message is None:
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            assert message.offset() < accepted_offsets[message.partition()], "Concurrent writes invalidate the test window"
            value = json.loads(message.value().decode("utf-8"))
            original = expected[value["event_id"]]
            assert value == original, "Wire payload changed, including bigint or UTF-8 fields"
            assert all(type(value[field]) is type(expected_value) for field, expected_value in original.items()), "Wire scalar type changed"
            assert message.key() == str(value["user_id"]).encode("utf-8")
            observed[value["event_id"]] += 1
            user_partitions[value["user_id"]].add(message.partition())
            position[message.partition()] = message.offset() + 1
            records.append({"event_id": value["event_id"], "user_id": value["user_id"],
                            "partition": message.partition(), "offset": message.offset()})
        assert observed == Counter(expected.keys()), "Missing, duplicate or unexpected event IDs"
        assert all(len(values) == 1 for values in user_partitions.values()), "Direct and HTTP routes chose different partitions"
        metric_status, metrics = http("/metrics")
        assert metric_status == 200 and counter(metrics) - before_count == 3
        assert http("/health")[0] == 200
        return {"status": "passed", "kind": "live_direct_http_wire_boundary", "run_id": run_id,
            "recorded_at_utc": datetime.now(timezone.utc).isoformat(), "topic": args.topic,
            "api_url": args.api_url, "source": "six generated C3 fixtures, not Kaggle",
            "direct_acknowledged": producer.delivered, "http_accepted": 3,
            "invalid_batch_status": 400, "empty_batch_status": 400, "nested_json_status": 400,
            "nested_json_bytes": len(nested_json), "negative_underflow_status": 400,
            "lone_surrogate_status": 400, "invalid_batches_offset_delta": 0,
            "collector_delivered_delta": 3, "category_id": base["category_id"],
            "start_offsets": start_offsets, "end_offsets": accepted_offsets,
            "records": records, "missing": 0, "duplicates": 0, "unexpected": 0,
            "same_partition_per_user_across_routes": True,
            "ids_sha256": hashlib.sha256("\n".join(sorted(observed)).encode()).hexdigest()}
    finally:
        consumer.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api-url", required=True)
    parser.add_argument("--bootstrap-servers", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--timeout", type=float, default=120)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = run(args)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(json.dumps({"status": result["status"], "output": str(args.output)}))


if __name__ == "__main__":
    main()
