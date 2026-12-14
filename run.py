"""Chạy các lệnh dự án không cần GNU Make: `python run.py <lệnh>` (Windows PowerShell/cmd đều được).

Makefile gọi vào đây nên hai cách dùng cho cùng kết quả. DAY, SPEED (và WORKERS, MODE nếu có) lấy từ biến môi trường.
"""
import glob
import os
import subprocess
import sys

COMPOSE = ["docker", "compose"]
# -T: không cấp TTY, chạy được cả trong CI/pipe
SPARK_SUBMIT = COMPOSE + ["exec", "-T", "spark-master", "/opt/spark/bin/spark-submit", "--master", "spark://spark-master:7077"]
DAY = os.environ.get("DAY", "2019-11-01")
SPEED = os.environ.get("SPEED", "100")
REPLAY_OPTS = [x for k in ("WORKERS", "MODE") if os.environ.get(k) for x in (f"--{k.lower()}", os.environ[k])]
# AUDIT_MANIFEST: đường dẫn trong repo (vd. data/verify/audit.json) -> đường dẫn trong container Spark (/opt/app/...)
_MANIFEST = os.environ.get("AUDIT_MANIFEST", "").replace("\\", "/")
VERIFY_OPTS = ["--audit-manifest", _MANIFEST if _MANIFEST.startswith("/") else "/opt/app/" + _MANIFEST.removeprefix("./")] if _MANIFEST else []

# shortcut: alias `local` tạo lại mỗi lần vì container minio không giữ config mc qua recreate
UPLOAD_SH = ("mc alias set -q local http://127.0.0.1:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD"
             " && mc cp /upload/*.csv local/$LAKE_BUCKET/raw/csv/")

TARGETS = {
    "up":       [COMPOSE + ["--profile", "monitoring", "up", "-d", "--build"]],
    "up-core":  [COMPOSE + ["up", "-d", "--build"]],
    "up-storage": [COMPOSE + ["up", "-d", "--build", "--wait",
                              "minio", "minio-init", "spark-master", "spark-worker-1", "spark-worker-2"]],
    "up-stream": [COMPOSE + ["up", "-d", "--build", "--wait", "kafka-1", "kafka-2", "kafka-3", "minio", "minio-init", "spark-master", "spark-worker-1", "spark-worker-2"]],
    "stream-drain": [SPARK_SUBMIT + ["/opt/app/src/storage/stream_to_bronze.py", "--source", "kafka", "--available-now"]],
    "test-checkpoint-binding": [SPARK_SUBMIT + ["/opt/app/tests/integration/checkpoint_binding_checks.py"]],
    "maintenance": [SPARK_SUBMIT + ["/opt/app/src/storage/maintenance.py", "--day", DAY, "--closed-before", os.environ.get("CLOSED_BEFORE", "")]],
    "test-maintenance": [SPARK_SUBMIT + ["/opt/app/tests/integration/maintenance_checks.py"]],
    "verify-sample": [SPARK_SUBMIT + ["/opt/app/src/monitoring/reconcile.py", "--sample", "--day", DAY]],
    "test-processing-queries": [SPARK_SUBMIT + ["/opt/app/tests/integration/processing_query_checks.py"]],
    "bench-e3": [["bash", "benchmarks/e3_latency.sh"]],
    "bench-e4b": [["bash", "benchmarks/e4_failover.sh"]],
    "bench-e5": [["bash", "benchmarks/e5_storage.sh"]],
    "down":     [COMPOSE + ["--profile", "monitoring", "down"]],
    "init-lake":          [SPARK_SUBMIT + ["/opt/app/src/storage/init_lake.py"]],
    "smoke-storage":      [SPARK_SUBMIT + ["/opt/app/src/storage/smoke_lake.py", "--sample"]],
    "smoke-storage-real": [SPARK_SUBMIT + ["/opt/app/src/storage/smoke_lake.py"]],
    "test-storage":       [SPARK_SUBMIT + ["/opt/app/tests/integration/storage_checks.py"]],
    "topics":   [[sys.executable, "-m", "src.ingestion.create_topics"]],
    "download": [[sys.executable, "-m", "src.sources.download"]],
    "upload":   [COMPOSE + ["exec", "-T", "minio", "sh", "-c", UPLOAD_SH]],
    "sample":   [SPARK_SUBMIT + ["/opt/app/src/sources/make_sample.py"]],
    "replay":   [[sys.executable, "-m", "src.sources.simulator", "--day", DAY, "--speed", SPEED, *REPLAY_OPTS]],
    "replay-week": [[sys.executable, "-m", "src.sources.simulator", "--day", "2019-11-01..2019-11-07",
                     "--mode", "producer", "--workers", "1", "--no-faults", "--speed", "1000", "--file", "data/raw/2019-Nov.csv"]],
    "stream":   [SPARK_SUBMIT + ["/opt/app/src/storage/stream_to_bronze.py", *(["--config", os.environ["STREAM_CONFIG"]] if os.environ.get("STREAM_CONFIG") else [])]],
    "stream-sample":      [SPARK_SUBMIT + ["/opt/app/src/storage/stream_to_bronze.py", "--source", "sample"]],
    "test-sample-bronze": [SPARK_SUBMIT + ["/opt/app/tests/integration/sample_bronze_checks.py"]],
    "sink":     [[sys.executable, "-m", "src.ingestion.register_sink"]],
    "verify":   [SPARK_SUBMIT + ["/opt/app/src/monitoring/reconcile.py", "--day", DAY, *VERIFY_OPTS]],
    # E6 injects faults and needs an isolated lake. Keep it outside the E1–E5 suite.
    "bench": [["bash", f] for f in sorted(glob.glob("benchmarks/e[1-5]*.sh"))]
             + [[sys.executable, "-m", "benchmarks.ingestion_runs", "summarize", "--plot"],
                [sys.executable, "-m", "benchmarks.collect_runs"],
                [sys.executable, "-m", "benchmarks.ingestion_runs", "--runs",
                 "benchmarks/results/consolidated/ingestion_runs.csv", "summarize", "--plot"]],
    "test":     [[sys.executable, "-m", "pytest", "-q"]],
}

if len(sys.argv) != 2 or sys.argv[1] not in TARGETS:
    sys.exit("usage: python run.py <" + "|".join(TARGETS) + ">")

for cmd in TARGETS[sys.argv[1]]:
    print("+", " ".join(cmd), flush=True)
    rc = subprocess.call(cmd)
    if rc:
        sys.exit(rc)
