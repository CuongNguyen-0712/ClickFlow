"""Create and verify Kafka topics without deleting or silently changing existing data."""
import argparse
import copy
import json
import os
import sys
import time

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic

from src.common.config import load
from src.ingestion import topic_readiness

TIMEOUT = 20


class TopicConfigurationError(RuntimeError):
    """The existing topic does not satisfy the requested data contract."""


def topic_definitions(document, partitions=None, topic=None):
    definitions = copy.deepcopy(document.get("topics", []))
    if not definitions:
        raise ValueError("topics must contain at least one definition")
    if topic is not None and len(definitions) != 1:
        raise ValueError("--topic requires a configuration containing exactly one topic")
    names = set()
    for definition in definitions:
        if partitions is not None:
            definition["partitions"] = partitions
        if topic is not None:
            definition["name"] = topic
        name = definition.get("name")
        if not isinstance(name, str) or not name.strip() or name in names:
            raise ValueError("topic names must be non-empty and unique")
        names.add(name)
        for field in ("partitions", "replication_factor"):
            value = definition.get(field)
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{name}: {field} must be a positive integer")
        definition["config"] = {str(k): str(v) for k, v in definition.get("config", {}).items()}
        minimum_isr = int(definition["config"].get("min.insync.replicas", "1"))
        if not 1 <= minimum_isr <= definition["replication_factor"]:
            raise ValueError(f"{name}: min.insync.replicas must be between 1 and replication_factor")
    return definitions


def _verify_topic_once(admin, definition, timeout):
    name = definition["name"]
    metadata = admin.list_topics(topic=name, timeout=timeout).topics.get(name)
    if metadata is None:
        raise KafkaException(KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART))
    if metadata.error is not None:
        raise KafkaException(metadata.error)
    differences = {}
    if len(metadata.partitions) != definition["partitions"]:
        differences["partitions"] = {"expected": definition["partitions"], "actual": len(metadata.partitions)}
    replication = {len(partition.replicas) for partition in metadata.partitions.values()}
    if replication != {definition["replication_factor"]}:
        differences["replication_factor"] = {"expected": definition["replication_factor"], "actual": sorted(replication)}
    resource = ConfigResource(ConfigResource.Type.TOPIC, name)
    actual = admin.describe_configs([resource], request_timeout=timeout)[resource].result(timeout=timeout)
    for key, expected in definition["config"].items():
        value = actual[key].value if key in actual else None
        if value != expected:
            differences[key] = {"expected": expected, "actual": value}
    if differences:
        raise TopicConfigurationError(f"{name}: configuration drift: {json.dumps(differences, sort_keys=True)}")


def _verify_topic(admin, definition):
    deadline = time.monotonic() + TIMEOUT
    while True:
        try:
            _verify_topic_once(admin, definition, max(0.1, deadline - time.monotonic()))
            return
        except KafkaException as exc:
            if (not exc.args or exc.args[0].code() != KafkaError.UNKNOWN_TOPIC_OR_PART
                    or time.monotonic() >= deadline):
                raise
            time.sleep(min(0.2, max(0, deadline - time.monotonic())))

def ensure_topics(definitions, admin):
    topics = [NewTopic(item["name"], num_partitions=item["partitions"],
                       replication_factor=item["replication_factor"], config=item["config"])
              for item in definitions]
    futures = admin.create_topics(topics, request_timeout=TIMEOUT, operation_timeout=TIMEOUT)
    results = []
    for definition in definitions:
        name = definition["name"]
        status = "created"
        try:
            futures[name].result(timeout=TIMEOUT)
        except KafkaException as exc:
            if not exc.args or exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
            status = "already_exists"
        _verify_topic(admin, definition)
        if status == "created":
            metadata = admin.list_topics(topic=name, timeout=TIMEOUT)
            topic_readiness.wait_for_brokers(metadata.brokers, name, definition["partitions"], timeout=TIMEOUT)
        results.append({"topic": name, "status": status, "partitions": definition["partitions"],
                        "replication_factor": definition["replication_factor"]})
    return results


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--partitions", type=int, help="Override partition count; use an isolated --topic for E2")
    parser.add_argument("--topic", help="Override the single configured topic name for an isolated experiment")
    parser.add_argument("--bootstrap-servers", help="Override host/internal Kafka bootstrap addresses")
    args = parser.parse_args(argv)
    try:
        definitions = topic_definitions(load("kafka_topics.yaml"), args.partitions, args.topic)
        bootstrap = args.bootstrap_servers or os.environ.get("KAFKA_BOOTSTRAP_SERVERS") or load()["kafka"]["bootstrap_servers"]
        admin = AdminClient({"bootstrap.servers": bootstrap, "socket.timeout.ms": TIMEOUT * 1000})
        for result in ensure_topics(definitions, admin):
            print(json.dumps({"event": "topic_ready", **result}), flush=True)
    except (KafkaException, ValueError, RuntimeError, TimeoutError) as exc:
        print(json.dumps({"event": "topic_setup_failed", "error": str(exc)}), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
