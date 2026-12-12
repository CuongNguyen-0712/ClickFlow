"""E6: prove per day that every injected corrupt record reached quarantine with the expected rule and every
injected duplicate was dropped, by event_id, against the fault_injector manifest (BIG-49).

Run inside spark-master after replaying each day with `--faults` and draining it into its own log:

    spark-submit src/monitoring/e6_quality.py --bronze s3a://lake/e6/bronze/events \
        --quarantine s3a://lake/e6/quarantine/events --days 2019-11-01..2019-11-07 \
        --manifest-dir /opt/app/data/manifests --drain-log-dir /opt/app/data/e6 --out /opt/app/data/e6/e6

The manifest's *expected* counts are never used as measurements: quarantine rows and bronze rows are read from
Delta, dropped duplicates from that day's driver log (`dedup_progress`). make verify's row equation does not hold
here by design: injected records are extra messages that are not in the CSV source.
"""
import argparse
import csv
import json
from datetime import date, timedelta
from pathlib import Path

COLUMNS = ('event_date', 'rows_source', 'rows_bronze', 'bronze_unique_ids', 'corrupt_injected',
           'corrupt_in_quarantine', 'corrupt_wrong_reason', 'quarantine_unexplained', 'duplicates_injected',
           'duplicates_dropped_measured', 'duplicate_ids_once_in_bronze', 'late_records_dropped', 'pass')
ID_PATTERN = r'"event_id"\s*:\s*"([0-9a-fA-F]{32})"'


def parse_days(value):
    first, _, last = value.partition('..')
    start, end = date.fromisoformat(first), date.fromisoformat(last or first)
    return [str(start + timedelta(days=i)) for i in range((end - start).days + 1)]


def drain_counters(path):
    """Stateful drops of one day's drain log. A batch re-run after a crash replays the same offsets
    from the checkpoint, so each batch_id counts once and its last report wins."""
    per_batch = {}
    for line in Path(path).read_text(encoding='utf-8', errors='replace').splitlines():
        start = line.find('{"event": "dedup_progress"')
        if start < 0:
            continue
        doc = json.loads(line[start:])
        per_batch[doc.get('batch_id')] = (doc.get('duplicates_dropped') or 0, doc.get('late_records_dropped') or 0)
    return sum(d for d, _ in per_batch.values()), sum(l for _, l in per_batch.values())


def day_result(day, *, rows_source, bronze_stats, quarantine_reasons, manifest, drops):
    """Pure comparison for one day (unit-tested). quarantine_reasons: {event_id: error_reason} of this day's ids."""
    expected = manifest['expected_reason']
    corrupt = {eid: expected[kind] for kind, ids in manifest['event_ids']['corrupt'].items() for eid in ids}
    found = {eid: reason for eid, reason in quarantine_reasons.items() if eid in corrupt}
    wrong = sum(1 for eid, reason in found.items() if reason != corrupt[eid])
    dup_ids = manifest['event_ids']['duplicate']
    once = sum(1 for eid in dup_ids if bronze_stats['dup_counts'].get(eid) == 1)
    row = {'event_date': day, 'rows_source': rows_source, 'rows_bronze': bronze_stats['rows'],
           'bronze_unique_ids': bronze_stats['unique'], 'corrupt_injected': len(corrupt),
           'corrupt_in_quarantine': len(found), 'corrupt_wrong_reason': wrong,
           'quarantine_unexplained': len(quarantine_reasons) - len(found),
           'duplicates_injected': len(dup_ids), 'duplicates_dropped_measured': drops[0],
           'duplicate_ids_once_in_bronze': once, 'late_records_dropped': drops[1]}
    row['pass'] = (row['rows_bronze'] == rows_source == row['bronze_unique_ids']
                   and row['corrupt_in_quarantine'] == row['corrupt_injected'] and wrong == 0
                   and row['quarantine_unexplained'] == 0 and once == len(dup_ids)
                   and drops == (len(dup_ids), 0) and manifest.get('complete') is True)
    return row


def main():
    from pyspark.sql import functions as F
    from src.common.config import load
    from src.common.spark_csv import read_source_csv
    from src.common.spark_session import get_spark
    from src.storage.init_lake import lake_paths

    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('--bronze', '--quarantine', '--days', '--manifest-dir', '--drain-log-dir', '--out'):
        parser.add_argument(name, required=True)
    parser.add_argument('--seed', type=int, default=42)
    args = parser.parse_args()
    days = parse_days(args.days)
    manifests = {d: json.loads((Path(args.manifest_dir) / f'faults_{d}_seed{args.seed}.json').read_text(encoding='utf-8'))
                 for d in days}
    spark = get_spark('e6-quality')
    spark.sparkContext.setLogLevel('WARN')
    try:
        source_path = lake_paths()['raw_csv'].rstrip('/') + '/' + load()['simulator']['files'][0]
        source = {str(r['d']): r['n'] for r in read_source_csv(spark, source_path)
                  .where(F.to_date('event_time').isin(days)).groupBy(F.to_date('event_time').alias('d')).count()
                  .withColumnRenamed('count', 'n').collect()}
        bronze = spark.read.format('delta').load(args.bronze).where(F.col('event_date').isin(days))
        totals = {str(r['event_date']): (r['rows'], r['unique']) for r in bronze.groupBy('event_date').agg(
            F.count('*').alias('rows'), F.countDistinct('event_id').alias('unique')).collect()}
        quarantine = (spark.read.format('delta').load(args.quarantine)
                      .select(F.regexp_extract('payload', ID_PATTERN, 1).alias('event_id'), 'error_reason'))
        all_ids = {eid: d for d, m in manifests.items() for ids in m['event_ids']['corrupt'].values() for eid in ids}
        q_rows = quarantine.collect()  # 0.1% of the load: small enough for the driver
        unattributed = sum(1 for r in q_rows if r['event_id'] not in all_ids)
        rows, null_rates = [], {}
        for d in days:
            dup_ids = manifests[d]['event_ids']['duplicate']
            dup_counts = {r['event_id']: r['count'] for r in bronze.where((F.col('event_date') == d)
                          & F.col('event_id').isin(dup_ids)).groupBy('event_id').count().collect()}
            rows_d, unique_d = totals.get(d, (0, 0))
            reasons = {r['event_id']: r['error_reason'] for r in q_rows if all_ids.get(r['event_id']) == d}
            rows.append(day_result(d, rows_source=source.get(d, 0),
                                   bronze_stats={'rows': rows_d, 'unique': unique_d, 'dup_counts': dup_counts},
                                   quarantine_reasons=reasons, manifest=manifests[d],
                                   drops=drain_counters(Path(args.drain_log_dir) / f'drain-{d}.log')))
            day_bronze = bronze.where(F.col('event_date') == d)
            null_rates[d] = day_bronze.select([F.round(F.avg(F.col(c).isNull().cast('double')) * 100, 4).alias(c)
                                               for c in ('category_code', 'brand', 'user_session', 'price')]).first().asDict()
        report = {'experiment': 'E6', 'bronze': args.bronze, 'quarantine': args.quarantine, 'seed': args.seed,
                  'quarantine_rows_total': len(q_rows), 'quarantine_not_in_any_manifest': unattributed,
                  'days': rows, 'null_rate_percent_bronze': null_rates,
                  'pass': unattributed == 0 and all(r['pass'] for r in rows)}
        Path(args.out + '.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
        with open(args.out + '.csv', 'w', encoding='utf-8', newline='') as target:
            writer = csv.DictWriter(target, fieldnames=COLUMNS)
            writer.writeheader()
            writer.writerows(rows)
        print(json.dumps({'event': 'e6_report', 'pass': report['pass'], 'out': args.out}), flush=True)
    finally:
        spark.stop()
    raise SystemExit(0 if report['pass'] else 2)


if __name__ == '__main__':
    main()
