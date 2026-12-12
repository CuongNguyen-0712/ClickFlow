"""E6 per-day proof: pass only when every injected fault is accounted for by event_id."""
from src.monitoring import e6_quality as e6

MANIFEST = {'complete': True, 'expected_reason': {'malformed_json': 'parse_error', 'negative_price': 'negative_price'},
            'event_ids': {'corrupt': {'malformed_json': ['a' * 32], 'negative_price': ['b' * 32]},
                          'duplicate': ['c' * 32]}}


def result(**changes):
    args = {'rows_source': 10, 'bronze_stats': {'rows': 10, 'unique': 10, 'dup_counts': {'c' * 32: 1}},
            'quarantine_reasons': {'a' * 32: 'parse_error', 'b' * 32: 'negative_price'},
            'manifest': MANIFEST, 'drops': (1, 0), **changes}
    return e6.day_result('2019-11-01', **args)


def test_all_faults_accounted_passes():
    assert result()['pass']


def test_missing_corrupt_record_fails():
    assert not result(quarantine_reasons={'a' * 32: 'parse_error'})['pass']


def test_wrong_reason_fails():
    row = result(quarantine_reasons={'a' * 32: 'parse_error', 'b' * 32: 'missing_id'})
    assert row['corrupt_wrong_reason'] == 1 and not row['pass']


def test_duplicate_kept_twice_or_drop_count_mismatch_fails():
    assert not result(bronze_stats={'rows': 10, 'unique': 10, 'dup_counts': {'c' * 32: 2}})['pass']
    assert not result(drops=(0, 0))['pass']
    assert not result(drops=(1, 1))['pass']


def test_bronze_must_equal_source():
    assert not result(rows_source=11)['pass']


def test_drain_counters_count_each_batch_once(tmp_path):
    line = '{"event": "dedup_progress", "run_id": "r", "batch_id": %d, "duplicates_dropped": 2, "late_records_dropped": 0}'
    log = tmp_path / 'drain.log'
    log.write_text('\n'.join(['noise', line % 0, line % 0, line % 1]), encoding='utf-8')
    assert e6.drain_counters(log) == (4, 0)


def test_drain_counters_rerun_batch_after_crash_counts_once(tmp_path):
    line = '{"event": "dedup_progress", "run_id": "%s", "batch_id": 7, "duplicates_dropped": %d, "late_records_dropped": 0}'
    log = tmp_path / 'drain.log'
    log.write_text('\n'.join([line % ('first', 3), '--- resume ---', line % ('second', 3)]), encoding='utf-8')
    assert e6.drain_counters(log) == (3, 0)


def test_parse_days_range():
    assert e6.parse_days('2019-11-06..2019-11-08') == ['2019-11-06', '2019-11-07', '2019-11-08']
