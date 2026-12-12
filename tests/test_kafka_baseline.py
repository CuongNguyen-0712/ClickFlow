import pytest

from benchmarks.kafka_baseline import baseline_commands, parse_summary


SUMMARY = ('1000000 records sent, 159464.200287 records/sec (60.83 MB/sec), '
           '150.47 ms avg latency, 652.00 ms max latency, 143 ms 50th, '
           '286 ms 95th, 372 ms 99th, 413 ms 99.9th.')


def test_uses_final_summary_instead_of_partial_progress_lines():
    output = '800715 records sent, 160143.0 records/sec (61.09 MB/sec), 162.3 ms avg latency, 652.0 ms max latency.\n' + SUMMARY
    result = parse_summary(output, expected_records=1000000)
    assert result['records'] == 1000000
    assert result['records_per_second'] == 159464.200287
    assert result['tool_mb_per_second'] == 60.83
    assert result['latency_ms'] == {'mean': 150.47, 'max': 652, 'p50': 143, 'p95': 286, 'p99': 372, 'p999': 413}


@pytest.mark.parametrize('output', ['', 'No acknowledgements', SUMMARY.replace('1000000', '999999')])
def test_missing_or_incomplete_final_summary_is_a_failed_run(output):
    with pytest.raises(ValueError):
        parse_summary(output, expected_records=1000000)


def test_commands_pin_comparable_topic_and_producer_controls():
    create, measure = baseline_commands('isolated.run', records=1000, record_size=400, project='validation')
    assert create[:6] == ['docker', 'compose', '--env-file', '.env.example', '-p', 'validation']
    assert '--if-not-exists' not in create
    assert create[create.index('--replication-factor') + 1] == '3'
    assert create[create.index('--partitions') + 1] == '6'
    assert 'min.insync.replicas=2' in create
    assert 'acks=all' in measure
    assert 'compression.type=lz4' in measure
    assert 'enable.idempotence=true' in measure
    assert measure[measure.index('--record-size') + 1] == '400'
