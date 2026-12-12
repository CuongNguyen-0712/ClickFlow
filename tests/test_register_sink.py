import json
from pathlib import Path

import httpx
import pytest

from src.ingestion.register_sink import register_sink


def configuration():
    return {'name': 'raw-s3-sink', 'config': {
        'connector.class': 'io.confluent.connect.s3.S3SinkConnector',
        'topics': 'ecom.events.raw', 's3.bucket.name': 'lake'}}


def client_with(handler):
    return httpx.Client(base_url='http://connect', transport=httpx.MockTransport(handler))


def test_validates_and_idempotently_puts_config_then_waits_for_running_tasks():
    requests = []
    polls = []

    def respond(request):
        requests.append((request.method, request.url.path))
        if request.url.path.endswith('/config/validate'):
            assert json.loads(request.content)['name'] == 'raw-s3-sink'
            return httpx.Response(200, json={'error_count': 0, 'configs': []})
        if request.method == 'PUT':
            return httpx.Response(200, json={'name': 'raw-s3-sink'})
        polls.append(1)
        tasks = [] if len(polls) == 1 else [{'id': 0, 'state': 'RUNNING'}]
        return httpx.Response(200, json={'connector': {'state': 'RUNNING'}, 'tasks': tasks})

    with client_with(respond) as client:
        result = register_sink(configuration(), client, wait_seconds=1, poll_seconds=0)
    assert result['connector']['state'] == 'RUNNING'
    assert requests[0][0] == 'PUT'
    assert ('PUT', '/connectors/raw-s3-sink/config') in requests
    assert len(polls) == 2
    assert all(method != 'POST' for method, _ in requests)


def test_invalid_connector_configuration_is_reported_before_registration():
    requests = []
    def respond(request):
        requests.append(request.url.path)
        return httpx.Response(200, json={'error_count': 1, 'configs': [
            {'definition': {'name': 'store.url'}, 'value': {'errors': ['Invalid endpoint']}}]})
    with client_with(respond) as client:
        with pytest.raises(ValueError, match='store.url'):
            register_sink(configuration(), client)
    assert len(requests) == 1


def test_failed_connector_task_is_not_reported_as_ready():
    def respond(request):
        if request.url.path.endswith('/config/validate'):
            return httpx.Response(200, json={'error_count': 0})
        if request.method == 'PUT':
            return httpx.Response(200, json={})
        return httpx.Response(200, json={'connector': {'state': 'RUNNING'}, 'tasks': [{'id': 0, 'state': 'FAILED'}]})
    with client_with(respond) as client:
        with pytest.raises(RuntimeError, match='FAILED'):
            register_sink(configuration(), client)


@pytest.mark.parametrize('timeout', [0, -1, float('inf'), float('nan')])
def test_invalid_wait_timeout_fails_before_any_request(timeout):
    def forbidden(request):
        raise AssertionError('Must validate timeout before touching Connect')
    with client_with(forbidden) as client:
        with pytest.raises(ValueError, match='wait_seconds'):
            register_sink(configuration(), client, wait_seconds=timeout)

def test_never_ready_connector_times_out_instead_of_claiming_success():
    def respond(request):
        if request.url.path.endswith('/config/validate'):
            return httpx.Response(200, json={'error_count': 0})
        if request.method == 'PUT':
            return httpx.Response(200, json={})
        return httpx.Response(200, json={'connector': {'state': 'RUNNING'}, 'tasks': []})
    with client_with(respond) as client:
        with pytest.raises(TimeoutError, match='did not reach RUNNING'):
            register_sink(configuration(), client, wait_seconds=0.01, poll_seconds=0)
