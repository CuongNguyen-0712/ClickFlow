"""Benchmark-only valid C3 -> isolated C4 Delta probe; not the production quality pipeline."""
import argparse
import json
import re
import time
from collections import Counter
from pathlib import Path

from benchmarks.ingestion_common import finite_timeout, reconcile, write_json


def validate_manifest(manifest):
    finite_timeout(manifest["timeout"])
    run_id = manifest["run_id"]
    ids = manifest["ids"]
    bucket = manifest["bucket"]
    if (not re.fullmatch(r"[a-f0-9]{32}", run_id)
            or not manifest["topic"].startswith("clickflow.bench.")
            or not 1 <= len(ids) <= 1_000_000 or len(set(ids)) != len(ids)
            or any(not isinstance(value, str) or not value for value in ids)
            or not 0 < manifest["timeout"] <= 3600
            or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket)):
        raise ValueError("Unsafe or unbounded Spark experiment manifest")
    prefix = f"s3a://{bucket}/benchmarks/ingestion/{run_id}"
    return prefix + "/bronze", prefix + "/checkpoint"


def offset_lag(end_offsets, progress, topic):
    if not progress:
        raise ValueError("No committed streaming progress")
    committed = progress[-1]["sources"][0]["endOffset"]
    if isinstance(committed, str):
        committed = json.loads(committed)
    committed = committed[topic]
    if set(committed) != set(end_offsets):
        raise ValueError("Streaming progress omitted a partition")
    differences = [int(end_offsets[p]) - int(committed[p]) for p in end_offsets]
    if any(value < 0 for value in differences):
        raise ValueError("Committed offsets exceed the producer snapshot")
    return sum(differences)


def record_progress(batch, seen, progress):
    if batch["numInputRows"] > 0 and batch["batchId"] not in seen:
        progress.append(batch)
        seen.add(batch["batchId"])
        return batch["numInputRows"]
    return 0


def run_probe(manifest, ready, cancel):
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F
    from src.common.config import load
    from src.common.schemas import BRONZE_TABLE_COLUMNS, EVENT_COLUMNS, ddl
    from src.common.spark_session import get_spark
    from src.storage.init_lake import contract_schema, table_contract

    target, checkpoint = validate_manifest(manifest)
    spark = get_spark("clickflow-benchmark-" + manifest["run_id"])
    spark.sparkContext.setLogLevel("WARN")
    query = None
    progress = []
    try:
        if DeltaTable.isDeltaTable(spark, target):
            raise ValueError("Refusing to append to an existing benchmark table")
        contract = table_contract("bronze")
        (DeltaTable.createIfNotExists(spark).location(target)
         .addColumns(contract_schema(spark, contract))
         .partitionedBy(*contract["partition_by"]).execute())
        kafka = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", load()["kafka"]["bootstrap_servers_internal"])
            .option("subscribe", manifest["topic"]).option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", 50000).option("failOnDataLoss", "true").load())
        parsed = kafka.select(F.from_json(F.col("value").cast("string"), ddl(EVENT_COLUMNS)).alias("event"),
            F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"))
        bronze = (parsed.select("event.*", "kafka_partition", "kafka_offset")
            .withColumn("ingested_at", F.current_timestamp()).withColumn("event_date", F.to_date("event_time"))
            .select(*[name for name, _ in BRONZE_TABLE_COLUMNS]))
        started = time.perf_counter()
        query = (bronze.writeStream.format("delta").outputMode("append")
            .partitionBy("event_date").option("checkpointLocation", checkpoint)
            .trigger(processingTime="1 second").start(target))
        Path(ready).write_text("ready", encoding="utf-8")
        deadline = started + manifest["timeout"]
        seen = set()
        received = 0
        while received < len(manifest["ids"]):
            if Path(cancel).exists():
                raise InterruptedError("Host requested benchmark cancellation")
            if time.perf_counter() >= deadline:
                raise TimeoutError("Spark probe did not commit the finite cohort before deadline")
            for batch in query.recentProgress:
                received += record_progress(batch, seen, progress)
            if not query.isActive and received < len(manifest["ids"]):
                raise RuntimeError(f"Streaming query stopped early: {query.exception()}")
            time.sleep(.25)
        elapsed = time.perf_counter() - started
        query.stop()
        query = None
        restored = spark.read.format("delta").load(target)
        observed = Counter(row.event_id for row in restored.select("event_id").collect())
        audit = reconcile(manifest["ids"], observed)
        if not audit["matched"]:
            raise RuntimeError(f"Bronze event-ID reconciliation failed: {audit}")
        return {"status": "passed", "path": target, "checkpoint": checkpoint,
                "rows": audit["observed"], "elapsed_seconds": elapsed,
                "bronze_records_per_second": audit["observed"] / elapsed,
                "reconciliation": audit, "progress": progress,
                "measurement": "finite_valid_C3_query_including_stream_startup",
                "master": spark.sparkContext.master}
    finally:
        if query is not None:
            query.stop()
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--result", required=True)
    parser.add_argument("--ready", required=True)
    parser.add_argument("--cancel", required=True)
    args = parser.parse_args()
    try:
        manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
        result = run_probe(manifest, args.ready, args.cancel)
    except BaseException as error:
        write_json(args.result, {"status": "failed", "error": f"{type(error).__name__}: {error}"})
        raise
    write_json(args.result, result)


if __name__ == "__main__":
    main()
