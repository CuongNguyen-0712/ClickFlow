"""Broker-origin readiness for freshly created RF3 Kafka topics."""
import math
import time
from datetime import datetime, timezone


def is_unknown_topic_metadata(error):
    from confluent_kafka import KafkaError

    return (isinstance(error, KafkaError)
            and error.code() in (KafkaError._UNKNOWN_TOPIC, KafkaError.UNKNOWN_TOPIC_OR_PART)
            and not error.fatal() and not error.txn_requires_abort())


def wait_for_brokers(brokers, topic, partitions, *, timeout=60.0, admin_factory=None,
                     clock=None, sleep=None):
    """Wait for two origin-verified observations from every advertised broker.

    timeout is a remaining duration in seconds, not an absolute clock value.
    Raises TimeoutError if readiness cannot be proven; other/fatal Kafka errors
    propagate. No records are produced or replayed by this function.
    """
    from confluent_kafka import KafkaException
    from confluent_kafka.admin import AdminClient

    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("timeout must be finite and positive")
    clock = time.perf_counter if clock is None else clock
    sleep = time.sleep if sleep is None else sleep
    deadline = clock() + timeout
    if len(brokers) < 3:
        raise RuntimeError("RF3 benchmark requires at least three advertised brokers")
    clients = {}
    for broker_id, broker in brokers.items():
        host = f"[{broker.host}]" if ":" in broker.host and not broker.host.startswith("[") else broker.host
        clients[broker_id] = (admin_factory or AdminClient)({"bootstrap.servers": f"{host}:{broker.port}"})
    observations = []
    for round_number in (1, 2):
        pending = set(clients)
        while pending:
            for broker_id in sorted(pending):
                remaining = deadline - clock()
                if remaining <= 0:
                    raise TimeoutError("Topic metadata did not propagate to every broker")
                ready, origin, detail = False, None, None
                try:
                    metadata = clients[broker_id].list_topics(topic=topic, timeout=min(5, remaining))
                    origin = metadata.orig_broker_id
                    detail = metadata.topics.get(topic)
                except KafkaException as error:
                    if not is_unknown_topic_metadata(error.args[0] if error.args else None):
                        raise
                else:
                    if detail is not None:
                        errors = [detail.error, *(part.error for part in detail.partitions.values())]
                        for error in errors:
                            if error is not None and not is_unknown_topic_metadata(error):
                                raise KafkaException(error)
                        ready = (origin == broker_id and all(error is None for error in errors)
                                 and len(detail.partitions) == partitions
                                 and all(part.leader >= 0 and len(part.isrs) >= 2
                                         for part in detail.partitions.values()))
                if clock() >= deadline:
                    raise TimeoutError("Topic metadata did not propagate to every broker")
                observations.append({"round": round_number, "broker_id": broker_id, "origin": origin,
                    "ready": ready, "at": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
                    "partition_count": len(detail.partitions) if detail is not None else None})
                if ready:
                    pending.remove(broker_id)
            if pending:
                sleep(min(.1, max(0, deadline - clock())))
        if round_number == 1:
            sleep(min(.2, max(0, deadline - clock())))
    return {"brokers": sorted(clients), "verified_rounds": 2, "observations": observations}
