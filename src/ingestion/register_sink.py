"""Validate, upsert and wait for the configured Kafka Connect S3 Sink."""
import argparse
import json
import math
import os
from pathlib import Path
import sys
import time
from urllib.parse import quote

import httpx

from src.common.config import ROOT


def register_sink(document, client, wait_seconds=120, poll_seconds=1):
    if not math.isfinite(wait_seconds) or wait_seconds <= 0:
        raise ValueError('wait_seconds must be positive and finite')
    if not math.isfinite(poll_seconds) or poll_seconds < 0:
        raise ValueError('poll_seconds must be non-negative and finite')
    name = document['name']
    config = {**document['config'], 'name': name}
    plugin = quote(config['connector.class'], safe='')
    response = client.put(f'/connector-plugins/{plugin}/config/validate', json=config, timeout=20)
    response.raise_for_status()
    validation = response.json()
    if validation['error_count']:
        errors = {item['definition']['name']: item['value']['errors']
                  for item in validation.get('configs', []) if item.get('value', {}).get('errors')}
        raise ValueError(f'Connector configuration rejected: {json.dumps(errors, sort_keys=True)}')
    connector_path = '/connectors/' + quote(name, safe='')
    response = client.put(connector_path + '/config', json=config, timeout=20)
    response.raise_for_status()
    deadline = time.monotonic() + wait_seconds
    while time.monotonic() < deadline:
        response = client.get(connector_path + '/status', timeout=min(20, max(0.1, deadline - time.monotonic())))
        if response.status_code not in (404, 409):
            response.raise_for_status()
            status = response.json()
            connector_state = status.get('connector', {}).get('state')
            task_states = {str(task['id']): task['state'] for task in status.get('tasks', [])}
            if connector_state == 'FAILED' or 'FAILED' in task_states.values():
                raise RuntimeError(f'Connector {name}: {connector_state}, tasks={task_states}')
            if connector_state == 'RUNNING' and task_states and set(task_states.values()) == {'RUNNING'}:
                return status
        time.sleep(min(poll_seconds, max(0, deadline - time.monotonic())))
    raise TimeoutError(f'Connector {name} did not reach RUNNING with active tasks within {wait_seconds}s')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--connect-url', default=os.environ.get('KAFKA_CONNECT_URL', 'http://localhost:8083'))
    parser.add_argument('--config', type=Path, default=ROOT / 'configs/connect/s3-sink.json')
    parser.add_argument('--wait-seconds', type=float, default=120)
    args = parser.parse_args(argv)
    try:
        document = json.loads(args.config.read_text(encoding='utf-8-sig'))
        if os.environ.get('LAKE_BUCKET'):
            document['config']['s3.bucket.name'] = os.environ['LAKE_BUCKET']
        with httpx.Client(base_url=args.connect_url.rstrip('/')) as client:
            status = register_sink(document, client, args.wait_seconds)
        print(json.dumps({'event': 'sink_ready', 'name': document['name'],
                          'connector_state': status['connector']['state'],
                          'task_states': [task['state'] for task in status['tasks']]}))
    except (OSError, ValueError, KeyError, RuntimeError, httpx.HTTPError) as exc:
        print(json.dumps({'event': 'sink_setup_failed', 'error': str(exc)}), file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
