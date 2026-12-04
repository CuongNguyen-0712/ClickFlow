"""Đọc CSV nguồn (C1) từ lake/raw/csv/ trên MinIO qua s3fs (endpoint lake.endpoint_host), parse bằng pyarrow theo chunk.

Dùng chung cho simulator, make_sample, reconcile (TV1). Mỗi chunk giữ cả dòng gốc (bytes, bỏ \\r\\n) và số dòng
vật lý trong file (header = dòng 1) để simulator tính event_id xác định.

Lọc theo ngày bằng so khớp 10 byte đầu dòng (event_time là cột đầu, dạng "2019-11-01 00:00:00 UTC") nên các dòng
khác ngày không phải parse. File Kaggle sắp theo event_time, vì vậy dừng đọc ngay khi gặp một chunk không còn dòng
nào của ngày cần lọc và mọi dòng trong chunk đều sau ngày đó.
"""
import io
import itertools
from dataclasses import dataclass

import pyarrow as pa
import pyarrow.csv as pv

from src.common.config import env, load
from src.common.schemas import SOURCE_COLUMNS

NAMES = [name for name, _ in SOURCE_COLUMNS]
HEADER = ",".join(NAMES).encode()
_ARROW = {"timestamp": pa.timestamp("s"), "string": pa.string(), "bigint": pa.int64(), "double": pa.float64()}
# timestamp không gắn tz: giá trị luôn là UTC, và pyarrow trên Windows không có tz database
_CONVERT = pv.ConvertOptions(
    column_types={name: _ARROW[type_] for name, type_ in SOURCE_COLUMNS},
    timestamp_parsers=["%Y-%m-%d %H:%M:%S UTC"],
    strings_can_be_null=True,
    null_values=[""],  # chỉ ô rỗng là null; brand "nan"/"na" vẫn là chuỗi
)
_READ = pv.ReadOptions(column_names=NAMES)


@dataclass
class Chunk:
    linenos: list   # số dòng vật lý trong file, header = 1
    lines: list     # bytes dòng gốc, không kèm \r\n
    table: pa.Table  # cùng thứ tự với lines, kiểu theo C1


def filesystem():
    import s3fs  # import muộn để test không cần s3fs/MinIO

    secret = env("MINIO_ROOT_PASSWORD")
    if not secret:
        raise RuntimeError("thiếu MINIO_ROOT_PASSWORD: copy .env.example thành .env (cùng file docker compose dùng)")
    return s3fs.S3FileSystem(
        key=env("MINIO_ROOT_USER", "minioadmin"),
        secret=secret,
        client_kwargs={"endpoint_url": load()["lake"]["endpoint_host"]},
    )


def source_path(name):
    return load()["lake"]["raw_csv"].split("://", 1)[1].rstrip("/") + "/" + name  # lake/raw/csv/<name>


def open_source(name, buffer_size=8 << 20):
    """Mở file nguồn trên MinIO dạng binary; BufferedReader cho readline tốc độ C thay vì vòng lặp Python của fsspec."""
    return io.BufferedReader(filesystem().open(source_path(name), "rb", block_size=buffer_size), buffer_size)


def parse(lines):
    """Parse các dòng CSV (bytes, không có header) thành bảng pyarrow theo C1."""
    return pv.read_csv(io.BytesIO(b"\n".join(lines) + b"\n"), read_options=_READ, convert_options=_CONVERT)


def iter_chunks(f, chunk_size=100_000, day=None):
    """Sinh Chunk từ file-like binary f. day = "YYYY-MM-DD" thì chỉ giữ dòng của ngày đó."""
    header = f.readline().rstrip(b"\r\n")
    if header != HEADER:
        raise ValueError(f"header không khớp C1: {header[:200]!r}")
    prefix = day.encode() if day else None
    lineno = 1
    while True:
        raw = list(itertools.islice(f, chunk_size))
        if not raw:
            return
        start, lineno = lineno + 1, lineno + len(raw)
        if prefix is None:
            linenos, lines = list(range(start, lineno + 1)), [l.rstrip(b"\r\n") for l in raw]
        else:
            linenos, lines = [], []
            for i, l in enumerate(raw):
                if l.startswith(prefix):
                    linenos.append(start + i)
                    lines.append(l.rstrip(b"\r\n"))
            if not lines:
                if min(l[:10] for l in raw) > prefix:
                    return  # đã qua ngày cần lọc
                continue
        lines_ok = [l for l in lines if l]
        if len(lines_ok) != len(lines):  # dòng trống (thường ở cuối file)
            linenos = [n for n, l in zip(linenos, lines) if l]
            lines = lines_ok
            if not lines:
                continue
        table = parse(lines)
        if table.num_rows != len(lines):
            raise ValueError(f"chunk từ dòng {start}: parse ra {table.num_rows} hàng, đọc {len(lines)} dòng")
        yield Chunk(linenos, lines, table)
