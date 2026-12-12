"""Vẽ docs/architecture.png từ sơ đồ ASCII trong README (chạy lại khi kiến trúc đổi).

    python docs/render_architecture.py
"""
from pathlib import Path

import matplotlib

matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

OUT = Path(__file__).with_name('architecture.png')
ZONES = {'Sources': '#E8F1FB', 'Ingestion': '#FDF1E3', 'Storage (MinIO, Delta Lake)': '#E9F6EC'}
# name: (x, y, w, h, text, zone colour key)
BOXES = {
    'kaggle': (0.2, 5.6, 2.2, 0.9, 'Kaggle\n2019-Nov.csv (~67 tr. dòng)', 'Sources'),
    'rawcsv': (0.2, 3.9, 2.2, 0.9, 'lake/raw/csv/\n(make download, make upload)', 'Storage (MinIO, Delta Lake)'),
    'sim': (0.2, 2.0, 2.2, 1.1, 'Simulator\nphát lại theo event_time\nSPEED, fault_injector', 'Sources'),
    'collector': (3.2, 0.4, 2.3, 1.0, 'Collector API (FastAPI)\nPOST /events ≤ 500', 'Ingestion'),
    'kafka': (6.2, 2.0, 2.6, 1.3, 'Kafka KRaft, 3 broker\necom.events.raw\n6 partition · RF 3 · minISR 2', 'Ingestion'),
    'spark': (9.6, 3.6, 2.4, 1.1, 'Spark Structured Streaming\nluật 1–4, dedup luật 5\ntrigger 10 s, checkpoint', 'Ingestion'),
    'connect': (9.6, 0.4, 2.4, 1.0, 'Kafka Connect\nS3 Sink', 'Ingestion'),
    'bronze': (12.8, 4.6, 2.5, 0.9, 'lake/bronze/events\nDelta, partition event_date', 'Storage (MinIO, Delta Lake)'),
    'quar': (12.8, 3.2, 2.5, 0.9, 'lake/quarantine/events\nDelta + error_reason', 'Storage (MinIO, Delta Lake)'),
    'rawkafka': (12.8, 0.4, 2.5, 1.0, 'lake/raw/ecom.events.raw/\nJSON gzip (nạp lại)', 'Storage (MinIO, Delta Lake)'),
    'monitor': (6.2, 5.4, 2.6, 1.1, 'Prometheus + Grafana\n"Ingestion health"', 'Ingestion'),
    'verify': (9.6, 5.6, 2.4, 0.9, 'make verify\nreconcile.py (đối soát/ngày)', 'Ingestion'),
}
ARROWS = [('kaggle', 'rawcsv', ''), ('rawcsv', 'sim', 's3fs'), ('sim', 'kafka', 'producer\nacks=all, lz4'),
          ('sim', 'collector', 'HTTP'), ('collector', 'kafka', ''), ('kafka', 'spark', ''),
          ('kafka', 'connect', ''), ('spark', 'bronze', ''), ('spark', 'quar', ''),
          ('connect', 'rawkafka', ''), ('bronze', 'verify', ''), ('kafka', 'monitor', '/metrics')]


def anchor(box, toward):
    x, y, w, h = BOXES[box][:4]
    tx, ty = BOXES[toward][0] + BOXES[toward][2] / 2, BOXES[toward][1] + BOXES[toward][3] / 2
    cx, cy = x + w / 2, y + h / 2
    dx, dy = tx - cx, ty - cy
    scale = min(w / 2 / abs(dx) if dx else 1e9, h / 2 / abs(dy) if dy else 1e9)
    return cx + dx * scale, cy + dy * scale


def main():
    figure, axis = plt.subplots(figsize=(16, 7.2))
    axis.set_xlim(0, 15.5)
    axis.set_ylim(-0.5, 6.7)
    axis.axis('off')
    for x, y, w, h, text, zone in BOXES.values():
        axis.add_patch(FancyBboxPatch((x, y), w, h, boxstyle='round,pad=0.05', fc=ZONES[zone], ec='#333', lw=1.2))
        axis.text(x + w / 2, y + h / 2, text, ha='center', va='center', fontsize=9)
    for start, end, label in ARROWS:
        a, b = anchor(start, end), anchor(end, start)
        axis.add_patch(FancyArrowPatch(a, b, arrowstyle='-|>', mutation_scale=14, lw=1.3, color='#444'))
        if label:
            axis.text((a[0] + b[0]) / 2, (a[1] + b[1]) / 2 + 0.12, label, fontsize=8, ha='center', color='#555')
    for i, (zone, colour) in enumerate(ZONES.items()):
        axis.add_patch(FancyBboxPatch((0.2 + i * 3.6, -0.35), 0.3, 0.2, boxstyle='square,pad=0', fc=colour, ec='#333'))
        axis.text(0.6 + i * 3.6, -0.25, zone, va='center', fontsize=9)
    axis.set_title('ClickFlow: Sources → Ingestion → Storage (Docker Compose, 1 máy)', fontsize=13, loc='left', x=0.38)
    figure.tight_layout()
    figure.savefig(OUT, dpi=150)
    print(OUT)


if __name__ == '__main__':
    main()
