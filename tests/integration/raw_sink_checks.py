"""Live synthetic C3 -> Kafka -> gzip JSON/MinIO smoke check (requires running sink)."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
from pathlib import Path
import time
import uuid

from confluent_kafka import Consumer, Producer, TopicPartition
import s3fs

from src.common.config import ROOT, load


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--topic', default=load()['kafka']['topic'])
    parser.add_argument('--records', type=int, default=300)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if not 1 <= args.records <= 10000:
        parser.error('records must be between 1 and 10000')
    sample = dict(line.split('=', 1) for line in (ROOT / '.env.example').read_text(encoding='utf-8-sig').splitlines()
                  if '=' in line and not line.lstrip().startswith('#'))
    bucket = os.environ.get('LAKE_BUCKET', sample['LAKE_BUCKET'])
    fs = s3fs.S3FileSystem(key=os.environ.get('MINIO_ROOT_USER', sample['MINIO_ROOT_USER']),
                         secret=os.environ.get('MINIO_ROOT_PASSWORD', sample['MINIO_ROOT_PASSWORD']),
                         endpoint_url=load()['lake']['endpoint_host'], use_listings_cache=False)
    bootstrap = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', load()['kafka']['bootstrap_servers'])
    consumer = Consumer({'bootstrap.servers': bootstrap, 'group.id': 'big29-smoke-' + uuid.uuid4().hex,
                         'enable.auto.commit': False})
    prefix = f'{bucket}/raw/{args.topic}/'
    run_id = uuid.uuid4().hex
    expected = {hashlib.sha256(f'{run_id}:{i}'.encode()).hexdigest() for i in range(args.records)}
    try:
        metadata = consumer.list_topics(args.topic, timeout=20).topics[args.topic]
        if metadata.error:
            raise RuntimeError(str(metadata.error))
        def offsets():
            return {str(p): consumer.get_watermark_offsets(TopicPartition(args.topic, p), timeout=20)[1]
                    for p in metadata.partitions}
        before = offsets()
        if sum(before.values()) > 10000:
            raise RuntimeError('Use a small isolated topic; this smoke check will not scan a large ingestion history')
        acks, errors = [], []
        def delivered(error, message):
            (errors if error else acks).append(str(error) if error else (message.partition(), message.offset()))
        producer = Producer({'bootstrap.servers': bootstrap, 'enable.idempotence': True, 'acks': 'all',
                             'compression.type': 'lz4'})
        produced_at = datetime.now(timezone.utc).isoformat()
        for index, event_id in enumerate(sorted(expected)):
            payload = {'event_time': '2019-11-01T00:00:00Z', 'event_type': 'view', 'product_id': index + 1,
                       'category_id': 1, 'category_code': None, 'brand': None, 'price': 1.25,
                       'user_id': 100000000 + index, 'user_session': None, 'event_id': event_id,
                       'source_file': '2019-Nov.csv', 'produced_at': produced_at}
            producer.produce(args.topic, key=str(payload['user_id']).encode(),
                             value=json.dumps(payload).encode(), on_delivery=delivered)
            producer.poll(0)
        remaining = producer.flush(30)
        if remaining or errors or len(acks) != args.records:
            raise RuntimeError(f'Delivery incomplete: outstanding={remaining}, acked={len(acks)}, errors={errors}')
        after = offsets()
        if sum(after.values()) - sum(before.values()) != args.records:
            raise RuntimeError(f'Offset delta does not match acknowledged fixtures: before={before}, after={after}')
        print(json.dumps({'event': 'smoke_records_acked', 'records': len(acks)}), flush=True)
        deadline = time.monotonic() + 150
        seen, paths = Counter(), []
        while time.monotonic() < deadline:
            paths = fs.glob(prefix + '**/*.gz')
            if len(paths) > 1000:
                raise RuntimeError('Smoke prefix contains more than 1000 objects')
            seen.clear()
            for path in paths:
                with fs.open(path, 'rb') as raw, gzip.GzipFile(fileobj=raw) as compressed:
                    data = compressed.read(16 * 1024 * 1024 + 1)
                if len(data) > 16 * 1024 * 1024:
                    raise RuntimeError('Smoke object expands beyond the 16 MiB bound')
                for line in data.splitlines():
                    event_id = json.loads(line).get('event_id')
                    if event_id in expected:
                        seen[event_id] += 1
            if set(seen) == expected:
                break
            time.sleep(2)
        if set(seen) != expected or any(count != 1 for count in seen.values()):
            raise RuntimeError(f'Raw sink reconciliation failed: expected={args.records}, found={sum(seen.values())}, unique={len(seen)}')
        if not paths or not all('/dt=' in path and '/hour=' in path for path in paths):
            raise RuntimeError('Sink objects do not use the agreed ingest-time dt/hour layout')
        result = {'kind': 'synthetic_C3_raw_sink_smoke', 'checked_at_utc': datetime.now(timezone.utc).isoformat(),
                  'topic': args.topic, 'prefix': prefix, 'acknowledged': len(acks), 'offsets_before': before,
                  'offsets_after': after, 'offset_delta': sum(after.values()) - sum(before.values()),
                  'raw_matching_rows': sum(seen.values()), 'unique_event_ids': len(seen), 'duplicate_rows': 0,
                  'objects': paths, 'format': 'gzip JSON lines', 'source': 'generated fixtures, not Kaggle data'}
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, indent=2) + '\n', encoding='utf-8')
        print(json.dumps({'event': 'sink_smoke_passed', 'result': str(args.output), 'records': len(seen)}))
    finally:
        consumer.close()


if __name__ == '__main__':
    main()
