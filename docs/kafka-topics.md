# BIG-23 — Kafka topic setup

`python run.py topics` (or `make topics`) reads `configs/kafka_topics.yaml` and
creates `ecom.events.raw`: six partitions, replication factor three,
`min.insync.replicas=2`, 1 GiB retention per partition and seven-day retention.
An identical existing topic returns `already_exists` and exit code zero.
A partition, replication or configuration mismatch reports expected/actual
values and exits one. This command never deletes a topic or changes its data.

```powershell
python run.py topics
python run.py topics  # safe repeat
python -m src.ingestion.create_topics --partitions 1 --topic ecom.bench.e2.p1.run1
```

Use a new topic for every E2 configuration/repetition: Kafka cannot shrink an
existing topic, and increasing partitions changes user-key placement. A name
override requires a YAML file with exactly one topic definition. The default
YAML and main ingestion topic stay unchanged during these experiments.

Bootstrap addresses come from `--bootstrap-servers`, then
`KAFKA_BOOTSTRAP_SERVERS`, then `pipeline.yaml -> kafka.bootstrap_servers`.
Use `kafka-1:9092,kafka-2:9092,kafka-3:9092` from a Docker container and
`localhost:29092,localhost:29093,localhost:29094` from the host. Each broker
request and future has a twenty-second timeout; authorization and transport
errors fail visibly.

Verification: `python -m pytest -q tests/test_create_topics.py` covers creation,
idempotent repeat, partition/RF/config drift, isolated topic overrides, invalid
partition counts and broker errors. Runtime verification on a running cluster
is `python run.py topics` twice, followed by Kafka UI's topic configuration tab.
