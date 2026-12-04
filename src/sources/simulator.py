"""Simulator v1: phát lại 1 ngày của CSV nguồn (lake/raw/csv/ trên MinIO) vào Kafka ecom.events.raw theo event_time.

    make replay DAY=2019-11-01 SPEED=100
    python -m src.sources.simulator --day 2019-11-01 --speed 100 [--limit N] [--dry-run]

- Đọc theo chunk qua src/sources/read_csv.py, lọc --day, phát theo thứ tự event_time (sắp ổn định trong chunk).
- SPEED = hệ số tăng tốc: khoảng cách event_time chia SPEED thành khoảng cách thời gian thực; 0 = nhanh nhất,
  giới hạn simulator.max_rate sự kiện/s.
- Chuyển sang message C3: event_time ISO-8601 UTC, event_id, source_file, produced_at (lúc gửi).
- event_id = blake2b-128 của "<source_file>:<số dòng>:" + dòng CSV gốc: xác định khi phát lại, và hai dòng gốc
  giống hệt nhau vẫn có hai id khác nhau nên bronze không xoá nhầm, đối soát số dòng vẫn khớp.
- Log JSON mỗi dòng (stdout): progress mỗi simulator.log_interval_s giây, done cuối cùng. /metrics ở cổng
  simulator.metrics_port (8001) cho Prometheus.
Exit code 1 nếu có sự kiện gửi lỗi hoặc còn kẹt khi flush.
"""
import argparse
import hashlib
import json
import logging
import sys
import time
from datetime import date, datetime, timezone

import pyarrow as pa
import pyarrow.compute as pc

from src.common.config import load
from src.sources import read_csv

MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]  # không dùng %b (phụ thuộc locale)
_PASS = ["event_type", "product_id", "category_id", "category_code", "brand", "price", "user_id", "user_session"]

log = logging.getLogger("simulator")


class JsonFormatter(logging.Formatter):
    def format(self, record):
        doc = {"ts": iso(time.time(), ms=True), "level": record.levelname.lower(), "msg": record.getMessage()}
        doc.update(getattr(record, "fields", {}))
        return json.dumps(doc, ensure_ascii=False)


def iso(epoch, ms=False):
    dt = datetime.fromtimestamp(epoch, timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S") + (f".{dt.microsecond // 1000:03d}" if ms else "") + "Z"


def source_file_for(day):
    return f"{day.year}-{MONTHS[day.month - 1]}.csv"


def event_id(source_file, lineno, line):
    h = hashlib.blake2b(f"{source_file}:{lineno}:".encode(), digest_size=16)
    h.update(line)
    return h.hexdigest()


def to_messages(chunk, source_file):
    """Chunk -> [(epoch giây, message C3 chưa có produced_at)], sắp ổn định theo event_time."""
    t = chunk.table
    epochs = pc.cast(t["event_time"], pa.int64()).to_pylist()
    cols = {name: t[name].to_pylist() for name in _PASS}
    out = []
    for i, (lineno, line) in enumerate(zip(chunk.linenos, chunk.lines)):
        msg = {"event_time": iso(epochs[i])}
        for name in _PASS:
            msg[name] = cols[name][i]
        msg["event_id"] = event_id(source_file, lineno, line)
        msg["source_file"] = source_file
        out.append((epochs[i], msg))
    out.sort(key=lambda m: m[0])
    return out


class Pacer:
    """Chờ tới thời điểm thực ứng với event_time. Trả về độ trễ so với lịch (giây, >= 0)."""

    def __init__(self, speed, max_rate):
        self.speed, self.max_rate = speed, max_rate
        self.t0 = self.e0 = None
        self.n = 0

    def wait(self, epoch):
        now = time.monotonic()
        if self.t0 is None:
            self.t0, self.e0 = now, epoch
        if self.speed > 0:
            target = self.t0 + max(epoch - self.e0, 0) / self.speed
        else:
            target = self.t0 + self.n / self.max_rate
        self.n += 1
        delay = target - now
        if delay > 0.002:
            time.sleep(delay)
            return 0.0
        return max(-delay, 0.0)


class DrySink:
    """Thay producer khi --dry-run: không gửi, coi như giao thành công."""

    failed = 0
    last_error = None

    def __init__(self):
        self.delivered = 0

    def send(self, value, key):
        self.delivered += 1

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=60):
        return 0


def make_metrics(port):
    from prometheus_client import Counter, Gauge, start_http_server

    start_http_server(port)
    return {
        "sent": Counter("simulator_events_sent", "Sự kiện đã đưa vào producer"),
        "delivered": Counter("simulator_events_delivered", "Sự kiện Kafka xác nhận ghi"),
        "failed": Counter("simulator_events_failed", "Sự kiện gửi lỗi", ["stage"]),
        "eps": Gauge("simulator_events_per_second", "Thông lượng gửi trong cửa sổ log gần nhất"),
        "lag": Gauge("simulator_schedule_lag_seconds", "Chậm so với lịch phát theo SPEED"),
        "event_time": Gauge("simulator_event_time_seconds", "event_time (epoch) của sự kiện vừa gửi"),
    }


def parse_args(argv=None):
    cfg = load()["simulator"]
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--day", required=True, type=date.fromisoformat, help="YYYY-MM-DD")
    ap.add_argument("--speed", type=float, default=cfg["speed"], help="hệ số tăng tốc; 0 = nhanh nhất (max_rate)")
    ap.add_argument("--file", help="tên file trên lake/raw/csv/ (mặc định suy từ --day, vd 2019-Nov.csv)")
    ap.add_argument("--limit", type=int, help="dừng sau N sự kiện (thử nhanh)")
    ap.add_argument("--dry-run", action="store_true", help="đọc + chuyển đổi nhưng không gửi Kafka")
    ap.add_argument("--metrics-port", type=int, default=cfg.get("metrics_port", 8001))
    args = ap.parse_args(argv)
    if args.speed < 0:
        ap.error("--speed phải >= 0")
    args.file = args.file or source_file_for(args.day)
    return args


def main(argv=None):
    for stream in (sys.stdout, sys.stderr):  # console Windows mặc định cp1252: log/--help tiếng Việt sẽ lỗi encode
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)

    args = parse_args(argv)
    cfg = load()
    sim = cfg["simulator"]
    day = args.day.isoformat()
    if args.file not in sim["files"]:
        log.warning("file ngoài simulator.files", extra={"fields": {"file": args.file, "files": sim["files"]}})

    metrics = make_metrics(args.metrics_port)
    if args.dry_run:
        sink = DrySink()
    else:
        from src.ingestion.producer import EventProducer

        def on_delivery(err, _msg):
            if err is None:
                metrics["delivered"].inc()
            else:
                metrics["failed"].labels("delivery").inc()

        sink = EventProducer(on_delivery=on_delivery)

    pacer = Pacer(args.speed, sim["max_rate"])
    interval = sim.get("log_interval_s", 5)
    sent = produce_errors = out_of_order = 0
    last_epoch = None
    lag = 0.0
    started = last_log = time.monotonic()
    last_sent = 0
    status = "done"

    def stats():
        return {"day": day, "file": args.file, "speed": args.speed, "sent": sent, "delivered": sink.delivered,
                "failed": sink.failed + produce_errors, "out_of_order": out_of_order,
                "event_time": iso(last_epoch) if last_epoch is not None else None}

    log.info("start", extra={"fields": {"day": day, "file": args.file, "speed": args.speed, "dry_run": args.dry_run,
                                        "topic": None if args.dry_run else cfg["kafka"]["topic"],
                                        "metrics_port": args.metrics_port}})
    try:
        with read_csv.open_source(args.file) as f:
            for chunk in read_csv.iter_chunks(f, sim["chunk_size"], day=day):
                for epoch, msg in to_messages(chunk, args.file):
                    if last_epoch is not None and epoch < last_epoch:
                        out_of_order += 1
                    else:
                        last_epoch = epoch
                    lag = pacer.wait(epoch)
                    msg["produced_at"] = iso(time.time(), ms=True)
                    try:
                        sink.send(msg, key=msg["user_id"])
                        sent += 1
                        metrics["sent"].inc()
                    except Exception as e:  # KafkaException: message quá lớn, producer đã đóng...
                        produce_errors += 1
                        metrics["failed"].labels("produce").inc()
                        log.error("produce lỗi", extra={"fields": {"event_id": msg["event_id"], "error": str(e)}})
                    metrics["event_time"].set(epoch)
                    now = time.monotonic()
                    if now - last_log >= interval:
                        eps = (sent - last_sent) / (now - last_log)
                        metrics["eps"].set(eps)
                        metrics["lag"].set(abs(lag))
                        log.info("progress", extra={"fields": {**stats(), "eps": round(eps, 1),
                                                               "eps_avg": round(sent / (now - started), 1),
                                                               "lag_s": abs(round(lag, 3))}})
                        last_log, last_sent = now, sent
                    if args.limit and sent >= args.limit:
                        break
                else:
                    continue
                break
    except KeyboardInterrupt:
        status = "interrupted"
    finally:
        remaining = sink.flush(60)
        elapsed = time.monotonic() - started
        fields = {**stats(), "remaining": remaining, "elapsed_s": round(elapsed, 1),
                  "eps_avg": round(sent / elapsed, 1) if elapsed else 0.0}
        if sink.last_error:
            fields["last_error"] = sink.last_error
        ok = fields["failed"] == 0 and remaining == 0
        (log.info if ok else log.error)(status, extra={"fields": fields})
    if sent == 0:
        log.error("không có sự kiện nào cho ngày này", extra={"fields": {"day": day, "file": args.file}})
        return 1
    return 0 if ok and status == "done" else 1


if __name__ == "__main__":
    sys.exit(main())
