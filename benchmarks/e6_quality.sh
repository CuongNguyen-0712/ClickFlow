#!/usr/bin/env bash
# E6 (BIG-49): replay each day with fault injection, drain it alone (per-day drop counters), then prove by event_id.
# Usage: bash benchmarks/e6_quality.sh [DAYS=2019-11-01..2019-11-07] [CONFIG=data/e6/pipeline-e6.yaml]
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
export MSYS_NO_PATHCONV=1
DAYS=${DAYS:-2019-11-01..2019-11-07}
CONFIG=${CONFIG:-data/e6/pipeline-e6.yaml}
RATE=${RATE:-15000}
ns=$(python -c "import yaml,sys;c=yaml.safe_load(open('$CONFIG',encoding='utf-8'))['lake'];print(c['bronze'].rstrip('/'),c['quarantine'].rstrip('/'))")
read -r bronze quarantine <<<"$ns"
days=$(python -c "from src.monitoring.e6_quality import parse_days;print(' '.join(parse_days('$DAYS')))")
mkdir -p data/e6
for day in $days; do
  python -m src.sources.simulator --day "$day" --speed 0 --max-rate "$RATE" --workers 1 --faults > "data/e6/replay-$day.log" 2>&1
  docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
    /opt/app/src/storage/stream_to_bronze.py --source kafka --config "/opt/app/$CONFIG" --available-now \
    > "data/e6/drain-$day.log" 2>&1
  echo "{\"event\": \"e6_day_done\", \"day\": \"$day\"}"
done
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  /opt/app/src/monitoring/e6_quality.py --bronze "$bronze" --quarantine "$quarantine" --days "$DAYS" \
  --manifest-dir /opt/app/data/manifests --drain-log-dir /opt/app/data/e6 --out /opt/app/data/e6/e6 \
  > data/e6/check.log 2>&1
cat data/e6/e6.csv
