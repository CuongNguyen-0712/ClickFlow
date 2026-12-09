"""Simulator: phát lại CSV nguồn (lake/raw/csv/ trên MinIO) theo event_time, vào Kafka hoặc qua Collector API (C2).

    make replay DAY=2019-11-01 SPEED=100
    python -m src.sources.simulator --day 2019-11-01 --speed 1000
    python -m src.sources.simulator --day 2019-11-01..2019-11-04 --speed 0 --workers 4   # nhiều ngày song song
    python -m src.sources.simulator --day 2019-11-01 --mode http                          # lô <= 500 tới C2

- SPEED = hệ số tăng tốc: khoảng cách event_time chia SPEED thành khoảng cách thời gian thực (×100, ×1000...).
  SPEED = 0 là chế độ tối đa cho benchmark: phát đều simulator.max_rate sự kiện/s, tính cho TỔNG các tiến trình
  (mỗi tiến trình max_rate / số tiến trình chạy đồng thời).
- --day nhận một ngày, danh sách "a,b" hoặc khoảng "a..b". Mỗi ngày chạy trong một tiến trình riêng (tối đa
  --workers tiến trình cùng lúc); tiến trình cha giữ /metrics ở simulator.metrics_port, metric gắn label day.
- simulator.mode (hoặc --mode): producer = confluent-kafka thẳng vào ecom.events.raw; http = POST lô
  <= collector.max_batch sự kiện tới collector.url, 400 thì bỏ lô, 503/lỗi mạng thì thử lại có backoff.
- Message theo C3: event_time ISO-8601 UTC, event_id, source_file, produced_at (lúc gửi; ở chế độ http là lúc
  sự kiện vào lô). event_id = blake2b-128 của "<source_file>:<số dòng>:" + dòng CSV gốc: xác định khi phát
  lại, hai dòng gốc giống hệt nhau vẫn khác id.
- Log JSON mỗi dòng (stdout): progress của từng tiến trình mỗi simulator.log_interval_s giây, done của từng
  ngày (speed_actual / rate_actual so với cấu hình, within_tolerance theo ±5%), summary khi chạy nhiều ngày.
- --faults (simulator.fault_injection.enabled): chèn bản ghi hỏng + trùng theo tỷ lệ và seed, ghi manifest
  data/manifests/faults_<day>_seed<seed>.json để đối soát E6 (xem src/sources/fault_injector.py).
Exit code 1 nếu có ngày gửi lỗi, còn kẹt khi flush, không có sự kiện hoặc bị ngắt.
"""
import argparse
import hashlib
import json
import logging
import math
import multiprocessing as mp
import os
import queue
import sys
import threading
import time
from concurrent.futures import ProcessPoolExecutor
from datetime import date, datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.compute as pc

from src.common.config import load
from src.sources import read_csv
from src.sources.fault_injector import FaultInjector

MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]  # không dùng %b (phụ thuộc locale)
TOLERANCE = 0.05  # Done khi đạt tốc độ cấu hình ±5%
REPORT_INTERVAL_S = 1.0  # chu kỳ worker gửi số liệu cho metrics

log = logging.getLogger("simulator")


# ---------------------------------------------------------------- tiện ích


class JsonFormatter(logging.Formatter):
    def format(self, record):
        doc = {"ts": iso(time.time(), ms=True), "level": record.levelname.lower(), "msg": record.getMessage()}
        doc.update(getattr(record, "fields", {}))
        return json.dumps(doc, ensure_ascii=False)


def setup_logging():
    for stream in (sys.stdout, sys.stderr):  # console Windows mặc định cp1252: log/--help tiếng Việt sẽ lỗi encode
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)


def iso(epoch, ms=False):
    dt = datetime.fromtimestamp(epoch, timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S") + (f".{dt.microsecond // 1000:03d}" if ms else "") + "Z"


class ProducedAt:
    """produced_at dạng bytes ISO-8601 mili giây; định dạng lại tối đa 1 lần mỗi ms."""

    def __init__(self):
        self._ms = None
        self._val = b""

    def now(self):
        t = time.time()
        ms = int(t * 1000)
        if ms != self._ms:
            self._ms = ms
            self._val = iso(ms / 1000, ms=True).encode()
        return self._val


def source_file_for(day):
    return f"{day.year}-{MONTHS[day.month - 1]}.csv"


def parse_days(spec):
    """"2019-11-01" | "2019-11-01,2019-11-03" | "2019-11-01..2019-11-07" -> [date]."""
    days = []
    for part in spec.split(","):
        part = part.strip()
        if ".." in part:
            a, b = (date.fromisoformat(x.strip()) for x in part.split("..", 1))
            if b < a:
                raise ValueError(f"khoảng ngày ngược: {part}")
            days += [a + timedelta(n) for n in range((b - a).days + 1)]
        elif part:
            days.append(date.fromisoformat(part))
    if not days:
        raise ValueError("thiếu ngày")
    return sorted(set(days))


def event_id(source_file, lineno, line):
    h = hashlib.blake2b(f"{source_file}:{lineno}:".encode(), digest_size=16)
    h.update(line)
    return h.hexdigest()


# ---------------------------------------------------------------- chuyển CSV -> payload C3

_CTRL = r"[\x00-\x1f]"


def _json_string(col):
    """Cột chuỗi -> cột JSON literal ("..." đã escape, hoặc null). Vector hoá bằng pyarrow; dòng nào có ký tự
    điều khiển (hiếm) thì để json.dumps xử lý."""
    if pc.any(pc.match_substring_regex(col, _CTRL)).as_py():
        return pa.array([json.dumps(v, ensure_ascii=False) for v in col.to_pylist()], pa.string())
    s = pc.replace_substring(pc.replace_substring(col, "\\", "\\\\"), '"', '\\"')
    return pc.fill_null(pc.binary_join_element_wise('"', s, '"', ""), "null")


def _json_number(col, finite=False):
    s = pc.cast(col, pa.string())
    if finite:  # NaN/inf không phải JSON hợp lệ: thành null để bronze đưa vào quarantine
        s = pc.if_else(pc.is_finite(col), s, pa.scalar(None, pa.string()))
    return pc.fill_null(s, "null")


def build_payloads(chunk, source_file):
    """Chunk -> (epochs, bodies, keys) sắp ổn định theo event_time.

    body là JSON C3 dạng bytes còn bỏ ngỏ đuôi `"produced_at":"`: lúc gửi nối <thời điểm> + `"}` (xem finish)
    nên không phải json.dumps từng sự kiện. key = user_id dạng bytes.
    """
    t = chunk.table
    ids = pa.array([event_id(source_file, n, line) for n, line in zip(chunk.linenos, chunk.lines)], pa.string())
    et = pc.replace_substring(pc.cast(t["event_time"], pa.string()), " ", "T")  # cast không cần tz database
    body = pc.binary_join_element_wise(
        '{"event_time":', pc.fill_null(pc.binary_join_element_wise('"', et, 'Z"', ""), "null"),
        ',"event_type":', _json_string(t["event_type"]),
        ',"product_id":', _json_number(t["product_id"]),
        ',"category_id":', _json_number(t["category_id"]),
        ',"category_code":', _json_string(t["category_code"]),
        ',"brand":', _json_string(t["brand"]),
        ',"price":', _json_number(t["price"], finite=True),
        ',"user_id":', _json_number(t["user_id"]),
        ',"user_session":', _json_string(t["user_session"]),
        ',"event_id":"', ids,
        f'","source_file":{json.dumps(source_file)},"produced_at":"',
        "",
    )
    order = pc.sort_indices(t, sort_keys=[("event_time", "ascending")], null_placement="at_end")  # sort ổn định
    epochs = pc.cast(t["event_time"], pa.int64()).take(order).to_pylist()
    bodies = pc.cast(body.take(order), pa.binary()).to_pylist()
    keys = pc.cast(pc.fill_null(pc.cast(t["user_id"], pa.string()), ""), pa.binary()).take(order).to_pylist()
    return epochs, bodies, keys


def finish(body, produced_at):
    return body + produced_at + b'"}'


def prefetch(items, depth=2):
    """Chạy iterator ở thread nền, giữ sẵn tối đa depth phần tử: đọc S3 + parse + dựng payload chồng lên lúc gửi."""
    q = queue.Queue(depth)
    done = object()
    stop = threading.Event()

    def put(item):
        while not stop.is_set():
            try:
                q.put(item, timeout=0.2)
                return True
            except queue.Full:
                pass
        return False

    def run():
        try:
            for item in items:
                if not put(item):
                    return  # bên đọc đã dừng (--limit, Ctrl+C)
        except BaseException as e:  # chuyển lỗi về thread chính
            put(e)
        put(done)

    thread = threading.Thread(target=run, daemon=True, name="prefetch")
    thread.start()
    try:
        while True:
            item = q.get()
            if item is done:
                return
            if isinstance(item, BaseException):
                raise item
            yield item
    finally:
        stop.set()
        thread.join(5)


# ---------------------------------------------------------------- nhịp phát


class Pacer:
    """Thời điểm thực (time.monotonic) phải gửi từng sự kiện.

    speed > 0: t0 + (event_time - e0) / speed, neo vào sự kiện đầu nên sai số không tích luỹ.
    speed = 0: đều max_rate sự kiện/s.
    """

    def __init__(self, speed, max_rate):
        self.speed, self.max_rate = speed, max_rate
        self.t0 = self.e0 = None
        self.n = 0

    def due(self, epoch, now):
        if self.t0 is None:
            self.t0, self.e0 = now, epoch
        self.n += 1
        if self.speed > 0:
            return self.t0 + max(epoch - self.e0, 0) / self.speed
        return self.t0 + (self.n - 1) / self.max_rate


def achieved(speed, max_rate, first_epoch, last_epoch, sent, elapsed):
    """Tốc độ thực đạt được so với cấu hình. speed > 0: hệ số = khoảng event_time / thời gian thực
    (từ sự kiện đầu tới sự kiện cuối); speed = 0: sự kiện/s so với max_rate của tiến trình."""
    if elapsed <= 0 or sent < 2:
        return {}
    if speed > 0:
        actual = (last_epoch - first_epoch) / elapsed
        target = speed
        out = {"speed_actual": round(actual, 2)}
    else:
        actual = (sent - 1) / elapsed
        target = max_rate
        out = {"rate_target": round(target, 1), "rate_actual": round(actual, 1)}
    err = actual / target - 1
    out.update({"error_pct": round(err * 100, 2), "within_tolerance": abs(err) <= TOLERANCE})
    return out


# ---------------------------------------------------------------- nơi gửi


class DrySink:
    """--dry-run: không gửi, coi như giao thành công."""

    failed = 0
    last_error = None

    def __init__(self):
        self.delivered = 0

    def send_raw(self, payload, key):
        self.delivered += 1

    def wait_until(self, t):
        delay = t - time.monotonic()
        if delay > 0:
            time.sleep(delay)

    def poll(self):
        pass

    def flush(self, timeout=60):
        return 0

    def stats(self):
        return {}


def kafka_sink():
    from src.ingestion.producer import EventProducer

    class KafkaSink(EventProducer):
        def wait_until(self, t):
            """Chờ bằng poll để vẫn phục vụ delivery callback trong lúc nghỉ."""
            while (delay := t - time.monotonic()) > 0:
                self._p.poll(delay)

        def poll(self):
            self._p.poll(0)

        def stats(self):
            return {}

    return KafkaSink()


class HttpSink:
    """Gom sự kiện thành lô <= max_batch rồi POST tới Collector API (C2).

    Lô gửi đi khi đủ max_batch hoặc sự kiện đầu lô đã chờ linger_s. 202 = cả lô đã vào Kafka; 400 = cả lô bị
    từ chối (lô nguyên tử), không thử lại; 503, 5xx khác, 429 và lỗi mạng thì thử lại tối đa retries lần với
    backoff luỹ thừa, hết lượt thì tính cả lô là lỗi.
    """

    def __init__(self, url, max_batch=500, linger_s=0.1, retries=5, timeout_s=10.0, client=None):
        import httpx

        self.url, self.max_batch, self.linger_s, self.retries = url, max_batch, linger_s, retries
        self._client = client or httpx.Client(timeout=timeout_s, headers={"Content-Type": "application/json"})
        self._transport_error = httpx.TransportError
        self._buf = []
        self._first = 0.0
        self.delivered = self.failed = 0
        self.last_error = None
        self.requests = {}  # mã HTTP (hoặc "error") -> số request
        self.latency_sum = 0.0
        self.batches = 0

    def send_raw(self, payload, key):
        if not self._buf:
            self._first = time.monotonic()
        self._buf.append(payload)
        if len(self._buf) >= self.max_batch:
            self._post()

    def poll(self):
        if self._buf and time.monotonic() - self._first >= self.linger_s:
            self._post()

    def wait_until(self, t):
        """Nghỉ tới t nhưng vẫn gửi lô đúng hạn linger."""
        while (now := time.monotonic()) < t:
            if self._buf:
                due = self._first + self.linger_s
                if now >= due:
                    self._post()
                    continue
                time.sleep(min(t, due) - now)
            else:
                time.sleep(t - now)

    def flush(self, timeout=60):
        if self._buf:
            self._post()
        return 0

    def stats(self):
        return {"http_requests": dict(self.requests), "http_latency_sum": self.latency_sum, "http_batches": self.batches}

    def _count(self, code, seconds):
        self.requests[code] = self.requests.get(code, 0) + 1
        self.latency_sum += seconds

    def _post(self):
        batch, self._buf = self._buf, []
        body = b"[" + b",".join(batch) + b"]"
        self.batches += 1
        for attempt in range(self.retries + 1):
            started = time.monotonic()
            try:
                r = self._client.post(self.url, content=body)
                code, text = r.status_code, r.text
            except self._transport_error as e:
                code, text = "error", f"{type(e).__name__}: {e}"
            self._count(str(code), time.monotonic() - started)
            if code == 202:
                self.delivered += len(batch)
                return
            retryable = code == "error" or code == 429 or (isinstance(code, int) and code >= 500)
            self.last_error = f"HTTP {code}: {text[:300]}"
            if not retryable or attempt == self.retries:
                break
            time.sleep(min(0.2 * 2 ** attempt, 5.0))
        self.failed += len(batch)
        fields = {"status": code, "batch": len(batch), "attempts": attempt + 1, "error": text[:500]}
        if code == 400:
            try:
                fields["errors"] = json.loads(text).get("errors", [])[:5]
            except (ValueError, AttributeError):
                pass
        log.error("http lô bị từ chối" if code == 400 else "http gửi lỗi", extra={"fields": fields})


def make_sink(mode, dry_run, cfg):
    if dry_run:
        return DrySink()
    if mode == "http":
        sim, col = cfg["simulator"], cfg["collector"]
        return HttpSink(col["url"], max_batch=min(col["max_batch"], 500), linger_s=sim.get("http_linger_ms", 100) / 1000,
                        retries=sim.get("http_retries", 5), timeout_s=sim.get("http_timeout_s", 10))
    return kafka_sink()


# ---------------------------------------------------------------- phát 1 ngày (chạy trong 1 tiến trình)

_report = None  # hàm nhận snapshot số liệu: Metrics.update (1 tiến trình) hoặc Queue.put (worker)


def replay_day(day, file, speed, max_rate, limit=None, mode="producer", dry_run=False, chunk_size=100_000,
               log_interval=5.0, worker=0, faults=None, seed=None):
    """Phát các sự kiện của day (YYYY-MM-DD) trong file; trả về dict tổng kết (có "ok").

    faults = simulator.fault_injection (bật/tắt bởi faults["enabled"]); seed ghi đè faults["seed"].
    """
    cfg = load()
    source_file = os.path.basename(file)  # --file có thể là đường dẫn local
    sink = make_sink(mode, dry_run, cfg)
    injector = FaultInjector.from_config(faults, day, source_file, mode, seed)
    if injector and mode == "http":
        log.warning("chế độ http chỉ chèn bản ghi trùng: bản ghi hỏng làm C2 từ chối cả lô",
                    extra={"fields": {"day": day}})
    pacer = Pacer(speed, max_rate)
    clock = ProducedAt()
    pid = os.getpid()
    sent = produce_errors = out_of_order = injected = 0
    first_epoch = last_epoch = None
    lag = 0.0
    started = time.monotonic()
    first_t = last_t = None
    last_log = last_report = started
    last_logged = 0
    status = "done"

    def base():
        return {"day": day, "worker": worker, "pid": pid, "file": source_file, "mode": "dry-run" if dry_run else mode,
                "speed": speed, "sent": sent, "delivered": sink.delivered, "failed": sink.failed + produce_errors,
                "out_of_order": out_of_order, "event_time": iso(last_epoch) if last_epoch is not None else None,
                **({"injected": injected} if injector else {})}

    def report(now, eps):
        if _report:
            _report({**base(), **sink.stats(), "failed_produce": produce_errors, "failed_delivery": sink.failed,
                     "eps": eps, "lag_s": lag, "event_time_epoch": last_epoch,
                     **achieved(speed, max_rate, first_epoch, last_epoch, sent, (last_t or now) - (first_t or now))})

    log.info("start", extra={"fields": {"day": day, "worker": worker, "pid": pid, "file": file, "speed": speed,
                                        "max_rate": max_rate if speed == 0 else None, "mode": mode,
                                        "dry_run": dry_run,
                                        "faults": {"seed": injector.seed, "corrupt_ratio": injector.corrupt_ratio,
                                                   "duplicate_ratio": injector.duplicate_ratio}
                                        if injector else None}})
    try:
        with read_csv.open_source(file) as f:
            batches = (build_payloads(c, source_file) for c in read_csv.iter_chunks(f, chunk_size, day=day))
            for epochs, bodies, keys in prefetch(batches):
                for epoch, body, key in zip(epochs, bodies, keys):
                    if epoch is None:  # event_time rỗng: phát ngay sau sự kiện trước
                        epoch = last_epoch if last_epoch is not None else 0
                    if last_epoch is not None and epoch < last_epoch:
                        out_of_order += 1
                    else:
                        last_epoch = epoch
                    now = time.monotonic()
                    target = pacer.due(epoch, now)
                    if target - now > 0.001:
                        sink.wait_until(target)
                        lag = 0.0
                    else:
                        lag = max(now - target, 0.0)
                    try:
                        sink.send_raw(finish(body, clock.now()), key)
                        sent += 1
                    except Exception as e:  # KafkaException: message quá lớn, producer đã đóng...
                        produce_errors += 1
                        log.error("produce lỗi", extra={"fields": {"day": day, "error": str(e)}})
                    if injector:  # bản ghi hỏng / trùng gửi ngay sau bản gốc, không tính vào sent và nhịp phát
                        for kind, extra, extra_key in injector.after(body, key):
                            try:
                                sink.send_raw(finish(extra, clock.now()), extra_key)
                                injected += 1
                            except Exception as e:
                                produce_errors += 1
                                log.error("produce lỗi", extra={"fields": {"day": day, "kind": kind, "error": str(e)}})
                    if first_t is None:
                        first_t, first_epoch = time.monotonic(), epoch
                    if sent & 0xFF == 0:  # kiểm tra đồng hồ mỗi 256 sự kiện
                        now = last_t = time.monotonic()
                        sink.poll()
                        if now - last_report >= REPORT_INTERVAL_S or now - last_log >= log_interval:
                            eps = (sent - last_logged) / (now - last_log) if now > last_log else 0.0
                            if now - last_log >= log_interval:
                                log.info("progress", extra={"fields": {
                                    **base(), "eps": round(eps, 1), "eps_avg": round(sent / (now - started), 1),
                                    "lag_s": round(lag, 3),
                                    **achieved(speed, max_rate, first_epoch, last_epoch, sent, now - first_t)}})
                                last_log, last_logged = now, sent
                            report(now, eps)
                            last_report = now
                    if limit and sent >= limit:
                        break
                else:
                    continue
                break
            last_t = time.monotonic()
    except KeyboardInterrupt:
        status = "interrupted"
    finally:
        last_t = last_t or time.monotonic()
        remaining = sink.flush(60)
        elapsed = time.monotonic() - started
        fields = {**base(), "remaining": remaining, "elapsed_s": round(elapsed, 1),
                  "eps_avg": round(sent / elapsed, 1) if elapsed else 0.0,
                  **achieved(speed, max_rate, first_epoch, last_epoch, sent, last_t - (first_t or last_t))}
        if sink.last_error:
            fields["last_error"] = sink.last_error
        if isinstance(sink, HttpSink):
            fields["http_requests"] = sink.requests
        ok = fields["failed"] == 0 and remaining == 0 and sent > 0 and status == "done"
        if injector:
            fields["faults"] = injector.summary()
            if not dry_run:  # manifest chỉ có nghĩa khi đã thật sự gửi; complete=false nếu gửi lỗi/bị ngắt
                fields["faults"]["manifest"] = injector.write_manifest(
                    (faults or {}).get("manifest_dir", "data/manifests"), sent_ok=ok)
        if sent == 0 and status == "done":
            status = "empty"
        level = log.error if not ok else log.warning if fields.get("within_tolerance") is False else log.info
        level(status, extra={"fields": fields})  # warning: gửi đủ nhưng lệch tốc độ cấu hình quá ±5%
        report(time.monotonic(), 0.0)
    return {**fields, "status": status, "ok": ok}


# ---------------------------------------------------------------- metrics (tiến trình cha)


class Metrics:
    """/metrics Prometheus, label day. Worker gửi snapshot luỹ kế; counter tăng theo phần chênh lệch."""

    def __init__(self, port):
        from prometheus_client import CollectorRegistry, start_http_server
        from prometheus_client import Counter as _Counter, Gauge as _Gauge

        self.registry = CollectorRegistry()
        Counter = lambda *a: _Counter(*a, registry=self.registry)  # noqa: E731
        Gauge = lambda *a: _Gauge(*a, registry=self.registry)  # noqa: E731
        start_http_server(port, registry=self.registry)
        self.counters = {
            "sent": Counter("simulator_events_sent", "Sự kiện đã đưa vào producer / lô HTTP", ["day"]),
            "delivered": Counter("simulator_events_delivered", "Sự kiện Kafka / Collector API xác nhận", ["day"]),
        }
        self.failed = Counter("simulator_events_failed", "Sự kiện gửi lỗi", ["day", "stage"])
        self.http = Counter("simulator_http_requests", "Request tới Collector API theo mã trả về", ["day", "code"])
        self.http_seconds = Counter("simulator_http_request_seconds", "Tổng thời gian request HTTP", ["day"])
        self.gauges = {
            "eps": Gauge("simulator_events_per_second", "Thông lượng của tiến trình trong cửa sổ gần nhất", ["day"]),
            "lag_s": Gauge("simulator_schedule_lag_seconds", "Chậm so với lịch phát", ["day"]),
            "event_time_epoch": Gauge("simulator_event_time_seconds", "event_time (epoch) của sự kiện vừa gửi", ["day"]),
            "speed_actual": Gauge("simulator_speed_actual", "Hệ số tăng tốc đạt được (SPEED > 0)", ["day"]),
            "rate_actual": Gauge("simulator_rate_actual", "Sự kiện/s đạt được ở chế độ tối đa", ["day"]),
            "error_pct": Gauge("simulator_speed_error_percent", "Sai lệch so với tốc độ cấu hình (%)", ["day"]),
        }
        self._last = {}

    def update(self, s):
        day = s["day"]
        prev = self._last.setdefault(day, {})

        def inc(counter, key, value):
            delta = value - prev.get(key, 0)
            if delta > 0:
                counter.inc(delta)
            prev[key] = value

        for name, c in self.counters.items():
            inc(c.labels(day), name, s.get(name, 0))
        inc(self.failed.labels(day, "produce"), "failed_produce", s.get("failed_produce", 0))
        inc(self.failed.labels(day, "delivery"), "failed_delivery", s.get("failed_delivery", 0))
        for code, n in s.get("http_requests", {}).items():
            inc(self.http.labels(day, code), f"http_{code}", n)
        inc(self.http_seconds.labels(day), "http_latency_sum", s.get("http_latency_sum", 0.0))
        for name, g in self.gauges.items():
            if s.get(name) is not None:
                g.labels(day).set(s[name])


def _init_worker(q):
    global _report
    setup_logging()
    _report = q.put


def run_parallel(jobs, workers, metrics):
    """Chạy mỗi ngày trong một tiến trình (spawn, chạy được trên Windows). Thread nền chuyển snapshot từ
    worker vào metrics và log progress_total."""
    ctx = mp.get_context("spawn")
    q = ctx.Queue()
    stop = threading.Event()
    latest = {}

    def drain():
        last_log = time.monotonic()
        interval = jobs[0]["log_interval"]
        while not stop.is_set() or not q.empty():
            try:
                s = q.get(timeout=0.5)
            except queue.Empty:
                s = None
            if s:
                metrics.update(s)
                latest[s["day"]] = s
            if time.monotonic() - last_log >= interval and latest:
                last_log = time.monotonic()
                running = [v for v in latest.values() if v.get("eps")]
                log.info("progress_total", extra={"fields": {
                    "processes": len(running), "sent": sum(v["sent"] for v in latest.values()),
                    "eps": round(sum(v["eps"] for v in running), 1)}})

    t = threading.Thread(target=drain, daemon=True, name="metrics")
    t.start()
    results = []
    with ProcessPoolExecutor(max_workers=workers, mp_context=ctx, initializer=_init_worker, initargs=(q,)) as ex:
        futures = [ex.submit(replay_day, **job) for job in jobs]
        for job, fut in zip(jobs, futures):
            try:
                results.append(fut.result())
            except KeyboardInterrupt:
                raise
            except Exception as e:
                log.error("tiến trình lỗi", extra={"fields": {"day": job["day"], "error": f"{type(e).__name__}: {e}"}})
                results.append({"day": job["day"], "ok": False, "status": "error", "sent": 0, "error": str(e)})
    stop.set()
    t.join(5)
    return results


# ---------------------------------------------------------------- CLI


def parse_args(argv=None):
    cfg = load()["simulator"]
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--day", required=True, help='YYYY-MM-DD, "a,b" hoặc khoảng "a..b"; mỗi ngày một tiến trình')
    ap.add_argument("--speed", type=float, default=cfg["speed"], help="hệ số tăng tốc; 0 = tối đa (max_rate)")
    ap.add_argument("--max-rate", type=float, default=cfg["max_rate"], help="sự kiện/s tổng khi speed = 0")
    ap.add_argument("--workers", type=int, help="số tiến trình chạy cùng lúc (mặc định = số ngày, tối đa số CPU)")
    ap.add_argument("--mode", choices=["producer", "http"], default=cfg.get("mode", "producer"))
    ap.add_argument("--file", help="tên file trên lake/raw/csv/ (mặc định suy từ ngày, vd 2019-Nov.csv) "
                                   "hoặc đường dẫn CSV local")
    ap.add_argument("--limit", type=int, help="mỗi ngày dừng sau N sự kiện (thử nhanh)")
    ap.add_argument("--dry-run", action="store_true", help="đọc + chuyển đổi nhưng không gửi")
    ap.add_argument("--metrics-port", type=int, default=cfg.get("metrics_port", 8001))
    fi = cfg.get("fault_injection") or {}
    ap.add_argument("--faults", action=argparse.BooleanOptionalAction, default=bool(fi.get("enabled")),
                    help="chèn bản ghi hỏng/trùng theo simulator.fault_injection (E6)")
    ap.add_argument("--seed", type=int, help=f"seed chèn lỗi (mặc định {fi.get('seed', 42)})")
    args = ap.parse_args(argv)
    try:
        args.days = parse_days(args.day)
    except ValueError as e:
        ap.error(f"--day: {e}")
    if args.speed < 0 or not math.isfinite(args.speed):
        ap.error("--speed phải >= 0")
    if args.max_rate <= 0:
        ap.error("--max-rate phải > 0")
    if args.workers is None:
        args.workers = min(len(args.days), os.cpu_count() or 1)
    if args.workers < 1:
        ap.error("--workers phải >= 1")
    return args


def main(argv=None):
    global _report
    setup_logging()
    args = parse_args(argv)
    cfg = load()
    sim = cfg["simulator"]
    faults = {**(sim.get("fault_injection") or {}), "enabled": args.faults}
    concurrency = min(args.workers, len(args.days))
    per_rate = args.max_rate / concurrency
    jobs = []
    for i, d in enumerate(args.days):
        file = args.file or source_file_for(d)
        if os.path.basename(file) not in sim["files"]:
            log.warning("file ngoài simulator.files", extra={"fields": {"file": file, "files": sim["files"]}})
        jobs.append({"day": d.isoformat(), "file": file, "speed": args.speed, "max_rate": per_rate, "limit": args.limit,
                     "mode": args.mode, "dry_run": args.dry_run, "chunk_size": sim["chunk_size"],
                     "log_interval": sim.get("log_interval_s", 5), "worker": i, "faults": faults, "seed": args.seed})
    metrics = Metrics(args.metrics_port)
    log.info("plan", extra={"fields": {"days": [j["day"] for j in jobs], "workers": concurrency,
                                       "speed": args.speed, "max_rate_total": args.max_rate if args.speed == 0 else None,
                                       "max_rate_per_process": round(per_rate, 1) if args.speed == 0 else None,
                                       "mode": "dry-run" if args.dry_run else args.mode,
                                       "faults": args.faults, "metrics_port": args.metrics_port}})
    started = time.monotonic()
    if len(jobs) == 1:
        _report = metrics.update
        results = [replay_day(**jobs[0])]
    else:
        try:
            results = run_parallel(jobs, concurrency, metrics)
        except KeyboardInterrupt:
            log.error("interrupted")
            return 1
        elapsed = time.monotonic() - started
        sent = sum(r.get("sent", 0) for r in results)
        log.info("summary", extra={"fields": {
            "days": len(results), "ok": sum(r["ok"] for r in results), "sent": sent,
            "delivered": sum(r.get("delivered", 0) for r in results),
            "failed": sum(r.get("failed", 0) for r in results), "elapsed_s": round(elapsed, 1),
            "eps_total": round(sent / elapsed, 1) if elapsed else 0.0,
            "per_day": {r["day"]: {k: r.get(k) for k in ("status", "sent", "eps_avg", "speed_actual", "rate_actual",
                                                         "error_pct", "within_tolerance", "injected")}
                        for r in results}}})
    return 0 if all(r["ok"] for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
