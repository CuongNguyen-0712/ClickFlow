"""Chèn bản ghi hỏng và bản ghi trùng theo tỷ lệ + seed để kiểm chứng quarantine (C5) và khử trùng ở bronze (E6).

Cấu hình: configs/pipeline.yaml -> simulator.fault_injection (enabled, corrupt_ratio, duplicate_ratio, seed,
manifest_dir). Simulator gọi FaultInjector.after(body, key) sau mỗi sự kiện gốc và gửi thêm các bản ghi trả về.

- Bản ghi hỏng được CHÈN THÊM, không thay bản gốc: lấy sự kiện vừa gửi, làm sạch về dạng hợp lệ (_clean) rồi
  phá đúng MỘT luật, gắn event_id mới. Mỗi bản ghi hỏng vì thế rơi vào quarantine với đúng error_reason dự kiến
  (EXPECTED_REASON), còn bronze vẫn nhận đủ mọi sự kiện gốc.
- Bản ghi trùng: gửi lại nguyên body của sự kiện gốc (cùng event_id, cùng key = cùng partition), chỉ khác
  produced_at như một lần producer retry. Luật 5 phải loại nó ở bronze, không ghi quarantine.
- Tái lập: mỗi ngày có RNG riêng tính từ (seed, source_file, day) nên kết quả không phụ thuộc số tiến trình hay
  thứ tự chạy; cùng seed + cùng dữ liệu => cùng vị trí, cùng loại lỗi, cùng event_id.
- Manifest JSON mỗi ngày (manifest_dir/faults_<day>_seed<seed>.json): số chèn theo loại và theo error_reason,
  số kỳ vọng ở bronze/quarantine, và danh sách event_id để đối soát chính xác.
"""
from collections.abc import Iterable, Mapping
from copy import deepcopy
from numbers import Real
from typing import Any
import math
import hashlib
import json
import os
import random
import re
from collections import Counter
from datetime import datetime, timezone

from src.common.config import ROOT
from src.common.schemas import EVENT_TYPES

# loại lỗi -> error_reason mà Storage phải ghi (C5, luật 1–4)
EXPECTED_REASON = {
    "malformed_json": "parse_error",
    "event_time_null": "bad_event_time",
    "event_time_out_of_range": "bad_event_time",
    "unknown_event_type": "bad_event_type",
    "null_product_id": "missing_id",
    "null_user_id": "missing_id",
    "negative_price": "negative_price",
}
KINDS = tuple(EXPECTED_REASON)
UNKNOWN_EVENT_TYPE = "remove_from_cart"
_UUID = re.compile(r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}")
_PLACEHOLDER = "2000-01-01T00:00:00.000Z"
_OPEN_TAIL = '"produced_at":"'


def day_seed(seed, source_file, day):
    """Seed riêng của một ngày: không phụ thuộc thứ tự/số tiến trình."""
    return int.from_bytes(hashlib.blake2b(f"{seed}:{source_file}:{day}".encode(), digest_size=8).digest(), "big")


def fault_id(event_id, kind):
    return hashlib.blake2b(f"{event_id}:fault:{kind}".encode(), digest_size=16).hexdigest()


def _decode(body):
    """body mở (thiếu giá trị produced_at) -> dict C3 không có produced_at."""
    d = json.loads(body + _PLACEHOLDER.encode() + b'"}')
    d.pop("produced_at", None)
    return d


def _encode(d):
    """dict C3 không có produced_at -> body mở, simulator.finish nối produced_at khi gửi."""
    s = json.dumps(d, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    return (s[:-1] + "," + _OPEN_TAIL).encode()


def _clean(d, day):
    """Đưa sự kiện gốc về dạng chắc chắn hợp lệ để mỗi bản ghi hỏng chỉ vi phạm đúng luật được chọn."""
    d = dict(d)
    if not isinstance(d.get("event_time"), str) or not d["event_time"].startswith(day):
        d["event_time"] = f"{day}T12:00:00Z"
    if d.get("event_type") not in EVENT_TYPES:
        d["event_type"] = "view"
    for name in ("product_id", "category_id", "user_id"):
        if type(d.get(name)) is not int:
            d[name] = 1
    price = d.get("price")
    d["price"] = abs(price) if type(price) in (int, float) else 1.0
    for name in ("category_code", "brand"):
        if d.get(name) is not None and not isinstance(d[name], str):
            d[name] = None
    if d.get("user_session") is not None and not _UUID.fullmatch(str(d["user_session"])):
        d["user_session"] = None
    return d


def looks_valid(d, day):
    return d == _clean(d, day)


def _shift_year(ts, years):
    return f"{int(ts[:4]) + years:04d}{ts[4:]}"


def corrupt(body, kind, day):
    """Sinh body mở của bản ghi hỏng loại kind từ body mở của sự kiện gốc. Trả về (body, event_id mới)."""
    d = _clean(_decode(body), day)
    d["event_id"] = fault_id(d["event_id"], kind)
    if kind == "malformed_json":
        # bỏ dấu " mở của key đầu tiên: dù nối produced_at thế nào cũng không parse được
        return b"{" + _encode(d)[2:], d["event_id"]
    if kind == "event_time_null":
        d["event_time"] = None
    elif kind == "event_time_out_of_range":
        d["event_time"] = _shift_year(d["event_time"], 1)  # đồng hồ client lệch: ngoài tháng của source_file
    elif kind == "unknown_event_type":
        d["event_type"] = UNKNOWN_EVENT_TYPE
    elif kind == "null_product_id":
        d["product_id"] = None
    elif kind == "null_user_id":
        d["user_id"] = None
    elif kind == "negative_price":
        d["price"] = -max(d["price"], 0.01)
    else:
        raise ValueError(f"loại lỗi lạ: {kind}")
    return _encode(d), d["event_id"]


class FaultInjector:
    """Quyết định sau mỗi sự kiện gốc có chèn bản ghi hỏng / trùng không. Không thread-safe: một injector / ngày."""

    def __init__(self, day, source_file, corrupt_ratio=0.001, duplicate_ratio=0.001, seed=42, corrupt_enabled=True):
        for name, r in (("corrupt_ratio", corrupt_ratio), ("duplicate_ratio", duplicate_ratio)):
            if not 0 <= r <= 1:
                raise ValueError(f"{name} phải trong [0, 1]: {r}")
        self.day, self.source_file, self.seed = day, source_file, seed
        self.corrupt_ratio = corrupt_ratio if corrupt_enabled else 0.0
        self.duplicate_ratio = duplicate_ratio
        self._rng = random.Random(day_seed(seed, source_file, day))
        self.source_events = 0
        self.by_kind = Counter()
        self.corrupt_ids = {k: [] for k in KINDS}
        self.duplicate_ids = []
        self.skipped = 0  # sự kiện gốc tự nó không hợp lệ: không nhân bản (trùng sẽ vào quarantine, sai đối soát)

    @classmethod
    def from_config(cls, cfg, day, source_file, mode="producer", seed=None):
        """cfg = simulator.fault_injection. None nếu tắt. Chế độ http chỉ chèn trùng: một bản ghi hỏng làm C2
        trả 400 cho cả lô 500 sự kiện, mất cả sự kiện hợp lệ."""
        if not cfg or not cfg.get("enabled"):
            return None
        return cls(day, source_file, cfg.get("corrupt_ratio", 0.001), cfg.get("duplicate_ratio", 0.001),
                   cfg.get("seed", 42) if seed is None else seed, corrupt_enabled=mode != "http")

    def after(self, body, key):
        """Gọi sau khi gửi sự kiện gốc (body mở, key). Trả về list (kind, body mở, key) cần gửi thêm ngay sau."""
        self.source_events += 1
        # luôn rút đủ 3 số mỗi sự kiện để chuỗi ngẫu nhiên không lệch theo kết quả trước đó
        r_dup, r_bad, r_kind = self._rng.random(), self._rng.random(), self._rng.random()
        out = []
        want_dup, want_bad = r_dup < self.duplicate_ratio, r_bad < self.corrupt_ratio
        if not (want_dup or want_bad):
            return out
        d = _decode(body)
        if want_dup:
            if looks_valid(d, self.day):
                out.append(("duplicate", body, key))
                self.duplicate_ids.append(d["event_id"])
                self.by_kind["duplicate"] += 1
            else:
                self.skipped += 1
        if want_bad:
            kind = KINDS[int(r_kind * len(KINDS))]
            bad, eid = corrupt(body, kind, self.day)
            out.append((kind, bad, key))
            self.corrupt_ids[kind].append(eid)
            self.by_kind[kind] += 1
        return out

    @property
    def injected(self):
        return sum(self.by_kind.values())

    def summary(self):
        corrupt_total = sum(self.by_kind[k] for k in KINDS)
        by_reason = Counter()
        for k in KINDS:
            by_reason[EXPECTED_REASON[k]] += self.by_kind[k]
        return {"seed": self.seed, "corrupt": corrupt_total, "duplicate": self.by_kind["duplicate"],
                "by_kind": {k: self.by_kind[k] for k in KINDS}, "by_reason": dict(by_reason),
                "skipped_invalid_source": self.skipped}

    def manifest(self, sent_ok=True):
        s = self.summary()
        return {
            "day": self.day, "source_file": self.source_file, "seed": self.seed,
            "corrupt_ratio": self.corrupt_ratio, "duplicate_ratio": self.duplicate_ratio,
            "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
            "complete": sent_ok,
            "source_events": self.source_events,
            "messages_sent": self.source_events + self.injected,
            "injected": {"corrupt": s["corrupt"], "duplicate": s["duplicate"], "by_kind": s["by_kind"],
                         "by_reason": s["by_reason"]},
            "skipped_invalid_source": self.skipped,
            # kỳ vọng ở Storage nếu sự kiện gốc đều hợp lệ (CSV Kaggle): bronze = nguồn, quarantine = số chèn hỏng
            "expected": {"bronze_rows": self.source_events, "quarantine_rows_injected": s["corrupt"],
                         "quarantine_by_reason_injected": s["by_reason"], "duplicates_dropped": s["duplicate"]},
            "event_ids": {"corrupt": self.corrupt_ids, "duplicate": self.duplicate_ids},
            "expected_reason": EXPECTED_REASON,
        }

    def write_manifest(self, manifest_dir="data/manifests", sent_ok=True):
        path = ROOT / manifest_dir if not os.path.isabs(manifest_dir) else manifest_dir
        os.makedirs(path, exist_ok=True)
        file = os.path.join(path, f"faults_{self.day}_seed{self.seed}.json")
        tmp = file + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.manifest(sent_ok), f, ensure_ascii=False, indent=1)
        os.replace(tmp, file)
        return file


def inject_duplicates(
    events: Iterable[Mapping[str, Any]],
    duplicate_ratio: float = 1.0,
    seed: int = 42,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Return shuffled originals plus ``floor(input_count * ratio)`` copies.

    Extras are sampled with replacement, so ratios above one are supported.
    Every returned record is independently deep-copied, including originals.
    A local random generator controls both selection and shuffling; calls with
    the same ordered input and seed reproduce the output without changing the
    process-global random state.

    Records must be mappings with nonblank string ``event_id`` values. Other
    values are preserved without schema validation. The manifest's expected
    dropped count assumes all emitted events pass quality rules and are within
    the deduplication watermark; it includes duplicates present in the input.
    """
    if isinstance(duplicate_ratio, bool) or not isinstance(duplicate_ratio, Real):
        raise TypeError("duplicate_ratio must be a finite nonnegative number")
    if not math.isfinite(duplicate_ratio) or duplicate_ratio < 0:
        raise ValueError("duplicate_ratio must be a finite nonnegative number")

    originals = []
    for index, event in enumerate(events):
        if not isinstance(event, Mapping):
            raise TypeError(f"event at index {index} must be a mapping")
        event_id = event.get("event_id")
        if not isinstance(event_id, str) or not event_id.strip():
            raise ValueError(f"event at index {index} needs a nonblank string event_id")
        originals.append(deepcopy(dict(event)))

    original_count = len(originals)
    injected_count = math.floor(original_count * duplicate_ratio)
    rng = random.Random(seed)
    records = originals + [deepcopy(rng.choice(originals)) for _ in range(injected_count)]
    rng.shuffle(records)
    unique_count = len({record["event_id"] for record in originals})
    manifest = {
        "original_records": original_count,
        "input_duplicate_records": original_count - unique_count,
        "injected_duplicates": injected_count,
        "emitted_records": len(records),
        "unique_event_ids": unique_count,
        "expected_duplicates_dropped": len(records) - unique_count,
        "seed": seed,
        "duplicate_ratio": duplicate_ratio,
    }
    return records, manifest
