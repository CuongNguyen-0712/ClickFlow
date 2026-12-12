"""Shared `ingestion_runs` table for E1..E6: one CSV row per measured run, mean per config, charts.

Experiments call `record_run(...)` (Python) or the `record` CLI (shell) once per run;
`make bench` ends with `summarize`, which averages every (experiment, config) group
and flags groups with fewer than MIN_RUNS runs instead of hiding them.

    python -m benchmarks.ingestion_runs record --experiment E1 --config compression=lz4,acks=all \
        --events 100000 --throughput 31872 --p95-ms 260 --artifact benchmarks/results/e1-<id>
    python -m benchmarks.ingestion_runs summarize [--plot]
"""
import argparse
import csv
import math
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean

from src.common.config import ROOT

RUNS_CSV = ROOT / 'benchmarks' / 'results' / 'ingestion_runs.csv'
MIN_RUNS = 3
COLUMNS = ('recorded_at', 'experiment', 'config', 'run_id', 'events', 'throughput_eps',
           'latency_p50_ms', 'latency_p95_ms', 'max_lag', 'artifact')
METRICS = ('events', 'throughput_eps', 'latency_p50_ms', 'latency_p95_ms', 'max_lag')


def config_key(config):
    """Stable `k=v;k=v` key so the same configuration always groups together."""
    if isinstance(config, str):
        config = dict(item.split('=', 1) for item in config.replace(';', ',').split(',') if item)
    if not config or any(not str(k) or any(c in str(k) + str(v) for c in ';=\n') for k, v in config.items()):
        raise ValueError('config needs non-empty keys; keys/values must not contain ; = or newline')
    return ';'.join(f'{k}={config[k]}' for k in sorted(config, key=str))


def _number(value, name):
    if value is None or value == '':
        return ''
    number = float(value)
    if not math.isfinite(number) or number < 0:
        raise ValueError(f'{name} must be a finite nonnegative number')
    return int(number) if number.is_integer() else number


def record_run(experiment, config, *, events, throughput_eps, latency_p50_ms=None,
               latency_p95_ms=None, max_lag=None, run_id='', artifact='', path=RUNS_CSV):
    """Append one measured run; unknown metrics stay empty, never 0."""
    if not experiment or not str(experiment).strip():
        raise ValueError('experiment is required')
    row = {'recorded_at': datetime.now(timezone.utc).isoformat(timespec='seconds'),
           'experiment': str(experiment).strip(), 'config': config_key(config), 'run_id': run_id,
           'events': _number(events, 'events'), 'throughput_eps': _number(throughput_eps, 'throughput_eps'),
           'latency_p50_ms': _number(latency_p50_ms, 'latency_p50_ms'),
           'latency_p95_ms': _number(latency_p95_ms, 'latency_p95_ms'),
           'max_lag': _number(max_lag, 'max_lag'), 'artifact': str(artifact)}
    if row['events'] == '' or row['throughput_eps'] == '':
        raise ValueError('events and throughput_eps are required')
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    new = not path.exists() or path.stat().st_size == 0
    with path.open('a', encoding='utf-8', newline='') as target:
        writer = csv.DictWriter(target, fieldnames=COLUMNS)
        if new:
            writer.writeheader()
        writer.writerow(row)
    return row


def summarize(path=RUNS_CSV):
    """Mean of each metric per (experiment, config); empty cells are excluded, not zeroed."""
    groups = {}
    with Path(path).open(encoding='utf-8', newline='') as source:
        for row in csv.DictReader(source):
            groups.setdefault((row['experiment'], row['config']), []).append(row)
    summary = []
    for (experiment, config), rows in sorted(groups.items()):
        item = {'experiment': experiment, 'config': config, 'runs': len(rows),
                'enough_runs': len(rows) >= MIN_RUNS}
        metrics = (*METRICS, 'query_ms') if 'query_ms' in rows[0] else METRICS
        for metric in metrics:
            values = [float(row[metric]) for row in rows if row[metric] != '']
            item[f'{metric}_mean'] = round(mean(values), 3) if values else ''
        summary.append(item)
    return summary


def write_summary(summary, path):
    with Path(path).open('w', encoding='utf-8', newline='') as target:
        metrics = (*METRICS, 'query_ms') if summary and 'query_ms_mean' in summary[0] else METRICS
        writer = csv.DictWriter(target, fieldnames=['experiment', 'config', 'runs', 'enough_runs',
                                                    *(f'{m}_mean' for m in metrics)])
        writer.writeheader()
        writer.writerows(summary)


def plot(summary, directory):
    """One PNG per experiment: mean throughput and mean p95 per config (report figures)."""
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt

    written = []
    for experiment in sorted({row['experiment'] for row in summary}):
        rows = [row for row in summary if row['experiment'] == experiment]
        labels = [f"{row['config']}\n(n={row['runs']})" for row in rows]
        metrics = {'throughput_eps_mean': 'Thông lượng (sự kiện/s)',
                   'latency_p95_ms_mean': 'Độ trễ p95 (ms)',
                   'query_ms_mean': 'Thời gian truy vấn (ms)'}
        available = [key for key in metrics if any(row.get(key) not in ('', None) for row in rows)]
        if not available:
            continue
        figure, axes = plt.subplots(1, len(available), squeeze=False,
                                    figsize=(9 * len(available), max(4, 0.55 * len(rows))))
        for axis, metric in zip(axes[0], available):
            measured = [(label, row[metric]) for label, row in zip(labels, rows)
                        if row.get(metric) not in ('', None)]
            axis.barh([label for label, _ in measured], [value for _, value in measured], color='#126878')
            axis.set_title(metrics[metric])
            axis.tick_params(axis='y', labelsize=8)
            axis.invert_yaxis()
        figure.suptitle(f'{experiment}: trung bình theo cấu hình (nguồn ingestion_runs.csv)')
        figure.tight_layout()
        target = Path(directory) / f'ingestion_runs_{experiment.lower()}.png'
        figure.savefig(target, dpi=150)
        plt.close(figure)
        written.append(target)
    return written


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--runs', type=Path, default=RUNS_CSV)
    sub = parser.add_subparsers(dest='command', required=True)
    rec = sub.add_parser('record', help='append one measured run')
    rec.add_argument('--experiment', required=True)
    rec.add_argument('--config', required=True, help='k=v,k=v')
    rec.add_argument('--events', required=True, type=float)
    rec.add_argument('--throughput', required=True, type=float, help='events/s')
    rec.add_argument('--p50-ms', type=float)
    rec.add_argument('--p95-ms', type=float)
    rec.add_argument('--max-lag', type=float)
    rec.add_argument('--run-id', default='')
    rec.add_argument('--artifact', default='')
    summ = sub.add_parser('summarize', help='mean per config -> ingestion_runs_summary.csv')
    summ.add_argument('--plot', action='store_true', help='also write ingestion_runs_<exp>.png')
    args = parser.parse_args(argv)
    if args.command == 'record':
        record_run(args.experiment, args.config, events=args.events, throughput_eps=args.throughput,
                   latency_p50_ms=args.p50_ms, latency_p95_ms=args.p95_ms, max_lag=args.max_lag,
                   run_id=args.run_id, artifact=args.artifact, path=args.runs)
        return 0
    if not args.runs.exists():
        print(f'No runs recorded yet: {args.runs}')
        return 0
    summary = summarize(args.runs)
    target = args.runs.with_name(args.runs.stem + '_summary.csv')
    write_summary(summary, target)
    for row in summary:
        if not row['enough_runs']:
            print(f"WARNING {row['experiment']} [{row['config']}]: {row['runs']} run(s) < {MIN_RUNS}")
    print(f'Summary: {target}')
    if args.plot:
        for figure in plot(summary, args.runs.parent):
            print(f'Figure: {figure}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
