import os
from functools import lru_cache
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]  # repo root trên host, /opt/app trong container Spark


@lru_cache
def load(name="pipeline.yaml"):
    return yaml.safe_load((ROOT / "configs" / name).read_text(encoding="utf-8"))


@lru_cache
def _dotenv():
    path = ROOT / ".env"
    if not path.exists():
        return {}
    pairs = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            pairs[k.strip()] = v.strip().strip("'\"")
    return pairs


def env(name, default=None):
    """Biến môi trường, không có thì lấy từ .env ở repo root (script chạy trên host không qua docker compose)."""
    return os.environ.get(name) or _dotenv().get(name) or default
