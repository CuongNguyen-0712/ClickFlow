"""Reproducible native Kafka baseline; records have approximately C3's byte size."""
import re


SUMMARY = re.compile(
    r"(\d+) records sent, ([\d.]+) records/sec \(([\d.]+) MB/sec\), "
    r"([\d.]+) ms avg latency, ([\d.]+) ms max latency, "
    r"([\d.]+) ms 50th, ([\d.]+) ms 95th, ([\d.]+) ms 99th, ([\d.]+) ms 99\.9th\."
)


def parse_summary(output, expected_records):
    matches = list(SUMMARY.finditer(output))
    if not matches:
        raise ValueError("Kafka performance tool did not return a complete final summary")
    values = matches[-1].groups()
    if int(values[0]) != expected_records:
        raise ValueError(f"Expected {expected_records} acknowledged records, got {values[0]}")
    return {"records": int(values[0]), "records_per_second": float(values[1]),
            "tool_mb_per_second": float(values[2]),
            "latency_ms": dict(zip(("mean", "max", "p50", "p95", "p99", "p999"),
                                    map(float, values[3:])))}


def baseline_commands(topic, records=1000000, record_size=400, project="ecom"):
    if records < 1 or record_size < 1:
        raise ValueError("records and record_size must be positive")
    compose = ["docker", "compose", "--env-file", ".env.example", "-p", project,
               "exec", "-T", "kafka-1"]
    create = compose + ["/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka-1:9092",
                        "--create", "--topic", topic, "--partitions", "6", "--replication-factor", "3",
                        "--config", "min.insync.replicas=2"]
    measure = compose + ["/opt/kafka/bin/kafka-producer-perf-test.sh", "--topic", topic,
                         "--num-records", str(records), "--record-size", str(record_size),
                         "--throughput", "-1", "--producer-props",
                         "bootstrap.servers=kafka-1:9092,kafka-2:9092,kafka-3:9092",
                         "acks=all", "compression.type=lz4", "enable.idempotence=true",
                         "linger.ms=20", "batch.size=262144", "delivery.timeout.ms=120000"]
    return create, measure


def main(argv=None):
    import argparse
    import json
    import math
    from datetime import datetime, timezone
    from pathlib import Path
    import subprocess
    import sys
    import uuid

    root = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--project', default='ecom', help='Existing Compose project running the cluster')
    parser.add_argument('--runs', type=int, default=3)
    parser.add_argument('--records', type=int, default=1000000)
    parser.add_argument('--record-size', type=int, default=400)
    parser.add_argument('--timeout', type=float, default=300, help='Seconds allowed per native tool invocation')
    parser.add_argument('--output', type=Path, help='New output directory (must not already exist)')
    args = parser.parse_args(argv)
    if min(args.runs, args.records, args.record_size) < 1 or not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error('runs, records, record-size and timeout must be positive and finite')
    run_id = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-' + uuid.uuid4().hex[:8]
    destination = args.output or root / 'benchmarks' / 'results' / ('kafka-baseline-' + run_id)
    destination.mkdir(parents=True, exist_ok=False)
    topic = 'ecom.bench.baseline.' + run_id
    create, measure = baseline_commands(topic, args.records, args.record_size, args.project)

    def execute(command, log):
        try:
            process = subprocess.run(command, cwd=root, text=True, capture_output=True, timeout=args.timeout)
        except subprocess.TimeoutExpired as exc:
            decode = lambda data: data.decode(errors='replace') if isinstance(data, bytes) else (data or '')
            log.write_text(decode(exc.stdout) + '\n' + decode(exc.stderr), encoding='utf-8')
            raise RuntimeError(f'Native command timed out; partial output: {log}') from exc
        output = process.stdout + '\n' + process.stderr
        log.write_text(output, encoding='utf-8')
        if process.returncode:
            raise RuntimeError(f'Native command exited {process.returncode}; output: {log}')
        return output

    try:
        execute(create, destination / 'create-topic.log')
        result = {'kind': 'kafka_native_baseline', 'topic': topic, 'record_size_bytes': args.record_size,
                  'record_payload': 'Kafka performance tool synthetic bytes, approximately C3-sized; not C3 JSON',
                  'partitions': 6, 'replication_factor': 3, 'min_insync_replicas': 2,
                  'create_command': create, 'measure_command': measure, 'runs': []}
        for iteration in range(1, args.runs + 1):
            started = datetime.now(timezone.utc).isoformat()
            log = destination / f'run-{iteration}.log'
            summary = parse_summary(execute(measure, log), args.records)
            result['runs'].append({'iteration': iteration, 'started_at_utc': started, 'raw_log': log.name, **summary})
            (destination / 'summary.json').write_text(json.dumps(result, indent=2) + '\n', encoding='utf-8')
        print(json.dumps({'event': 'baseline_complete', 'result': str(destination / 'summary.json')}))
    except (OSError, RuntimeError, ValueError) as exc:
        print(json.dumps({'event': 'baseline_failed', 'error': str(exc)}), file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
