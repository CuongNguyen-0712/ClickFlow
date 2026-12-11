"""ingestion_runs: one row per run, mean per config, unknown metrics are never zero."""
import csv

import pytest

from benchmarks import ingestion_runs as runs


def test_config_key_is_order_independent():
    assert runs.config_key({'acks': 'all', 'compression': 'lz4'}) == runs.config_key('compression=lz4,acks=all')


@pytest.mark.parametrize('config', [{}, {'a': 'x;y'}, 'novalue'])
def test_config_key_rejects_ambiguous_configs(config):
    with pytest.raises(ValueError):
        runs.config_key(config)


def test_record_and_summarize_mean_per_config(tmp_path):
    path = tmp_path / 'ingestion_runs.csv'
    for throughput, p95 in ((100, 10), (200, None), (300, 30)):
        runs.record_run('E1', {'acks': 'all'}, events=1000, throughput_eps=throughput,
                        latency_p95_ms=p95, path=path)
    runs.record_run('E1', {'acks': '1'}, events=1000, throughput_eps=50, path=path)
    with path.open(encoding='utf-8') as source:
        rows = list(csv.DictReader(source))
    assert len(rows) == 4 and rows[1]['latency_p95_ms'] == ''
    summary = {row['config']: row for row in runs.summarize(path)}
    assert summary['acks=all']['runs'] == 3 and summary['acks=all']['enough_runs']
    assert summary['acks=all']['throughput_eps_mean'] == 200
    assert summary['acks=all']['latency_p95_ms_mean'] == 20  # empty p95 excluded, not counted as 0
    assert not summary['acks=1']['enough_runs'] and summary['acks=1']['latency_p95_ms_mean'] == ''


@pytest.mark.parametrize('bad', [{'events': -1}, {'throughput_eps': float('nan')}, {'events': None}])
def test_record_rejects_invalid_measurements(tmp_path, bad):
    values = {'events': 10, 'throughput_eps': 5, **bad}
    with pytest.raises(ValueError):
        runs.record_run('E1', 'a=b', path=tmp_path / 'r.csv', **values)


def test_cli_summarize_writes_summary_and_figure(tmp_path):
    path = tmp_path / 'ingestion_runs.csv'
    assert runs.main(['--runs', str(path), 'record', '--experiment', 'E2', '--config', 'partitions=6',
                      '--events', '100', '--throughput', '10', '--p95-ms', '4']) == 0
    assert runs.main(['--runs', str(path), 'summarize', '--plot']) == 0
    assert (tmp_path / 'ingestion_runs_summary.csv').exists()
    assert (tmp_path / 'ingestion_runs_e2.png').stat().st_size > 0
