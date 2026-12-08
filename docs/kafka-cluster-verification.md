# BIG-22 — Three-broker KRaft verification

The pinned `apache/kafka:3.8.1` cluster uses three combined broker/controller
nodes, a 2-of-3 controller quorum and 512 MiB heaps. Brokers advertise
`kafka-N:9092` inside Docker and `localhost:29092..29094` to host clients.
Kafka UI now starts after all broker healthchecks pass. Clean leader election
is explicit; an out-of-sync replica cannot become leader merely to keep
writes available. The 30-second healthcheck startup period allows a cold
three-node quorum to elect its controller before failures count.

```powershell
docker compose --env-file .env.example up -d --wait --wait-timeout 180 kafka-1 kafka-2 kafka-3 kafka-ui
docker compose --env-file .env.example ps
docker compose --env-file .env.example exec -T kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka-1:9092 describe --status
docker compose --env-file .env.example exec -T kafka-1 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092
python -c "from confluent_kafka.admin import AdminClient; m=AdminClient({'bootstrap.servers':'localhost:29092,localhost:29093,localhost:29094'}).list_topics(timeout=20); print(sorted(m.brokers)); assert set(m.brokers)=={1,2,3}"
```

Expected: all three brokers healthy; quorum has a leader and voters 1/2/3;
the host metadata request sees all three brokers. Open
[Kafka UI](http://localhost:8080) and verify the `ecom` cluster has three live
brokers. The listener on port 9093 is controller-only and is never used by
producers or consumers.

For the coordinated failover rehearsal, create a dedicated RF=3 topic, send
acknowledged records, stop only `kafka-2`, send more records with `acks=all`,
and start that broker again. BIG-30 provides the automated count/dedup proof;
this setup check alone is not a proof of end-to-end exactly-once delivery.
Kafka logs retain the existing project behavior: they live in each container.
`stop`/`start` keeps those logs; removing/recreating containers discards them.
Do not use `down` as a recovery procedure for accepted Kafka records.

## Four-machine handoff

Each teammate runs the above checks independently on their own machine and
records the commit, Docker version, broker health, quorum voter/leader output,
UI screenshot and failover result. Cross-machine sign-off is a separate
acceptance check; one host's result does not certify all four machines.

| Machine / owner | Commit | Startup, listeners and UI | Broker-stop rehearsal |
|---|---|---|---|
| TV1 | awaiting teammate run | not yet signed off | not yet signed off |
| TV2 | recorded with integration evidence | see validation artifacts | see BIG-30 |
| TV3 | awaiting teammate run | not yet signed off | not yet signed off |
| TV4 | awaiting teammate run | not yet signed off | not yet signed off |

Observed on TV2: all three brokers healthy after applying this branch, quorum leader 1 / voters 1,2,3 / follower lag 0; host metadata sees all three brokers. [Machine-readable evidence](kafka-cluster-20261208.json) and [Kafka UI screenshot](kafka-ui-20261208.png) show one online cluster with three brokers and six topic partitions.

