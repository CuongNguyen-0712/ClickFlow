"""Ghép các chương theo report/outline.md thành report/ClickFlow_report.pdf (BIG-59).

    uv run --with markdown python report/build_pdf.py [--browser "C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe"]

Markdown -> một file HTML (ảnh và liên kết tương đối tính từ report/), rồi in PDF bằng Edge/Chrome headless.
"""
import argparse
import re
import shutil
import subprocess
from pathlib import Path

import markdown

REPORT = Path(__file__).resolve().parent
ROOT = REPORT.parent
# Thứ tự ghép theo outline.md; phụ lục cuối.
PARTS = ['ch01_introduction.md', 'ch02_kafka.md', 'ch02_data_lake_delta.md', 'ch03_data.md',
         'ch04_ingestion.md', 'ch04_storage.md', 'ch05_setup.md', 'ch06_experiments.md',
         'ch06_ingestion_experiments.md', 'ch07_demo.md', 'ch08_discussion.md', 'ch09_conclusion.md',
         'appendix_kafka_contracts.md', 'references_storage.md', '../docs/contribution.md', '../docs/ai_usage.md']
BROWSERS = ['C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe',
            'C:/Program Files/Google/Chrome/Application/chrome.exe', 'google-chrome', 'chromium', 'msedge']
CSS = """
@page { size: A4; margin: 18mm 16mm; }
body { font-family: 'Segoe UI', 'Noto Sans', Arial, sans-serif; font-size: 10.5pt; line-height: 1.45; color: #111; }
h1 { page-break-before: always; font-size: 18pt; border-bottom: 2px solid #333; padding-bottom: 4px; }
h1.cover { page-break-before: avoid; font-size: 26pt; border: none; margin-top: 35%; }
h2 { font-size: 13.5pt; margin-top: 1.2em; } h3 { font-size: 11.5pt; }
table { border-collapse: collapse; width: 100%; font-size: 8.5pt; margin: 0.6em 0; page-break-inside: auto; }
th, td { border: 1px solid #999; padding: 3px 5px; vertical-align: top; word-break: break-word; }
th { background: #eee; } tr { page-break-inside: avoid; }
code { font-family: Consolas, monospace; font-size: 8.8pt; background: #f3f3f3; padding: 0 2px; word-break: break-all; }
pre { background: #f3f3f3; padding: 6px; font-size: 8pt; white-space: pre-wrap; page-break-inside: avoid; }
img { max-width: 100%; page-break-inside: avoid; } blockquote { color: #444; border-left: 3px solid #bbb; margin-left: 0; padding-left: 8px; }
.draft { color: #a00; font-weight: bold; }
"""


def chapter_html(path):
    text = path.read_text(encoding='utf-8')
    # Mermaid/ASCII giữ nguyên trong <pre>; markdown 'tables' + 'fenced_code' đủ cho các chương hiện có.
    return markdown.markdown(text, extensions=['tables', 'fenced_code', 'sane_lists'])


def build(out, browser, draft_note):
    body = [f'<h1 class="cover">ClickFlow — Báo cáo đồ án Big Data</h1>'
            f'<p>Sources → Ingestion → Storage · Nhóm 4 thành viên (TV1–TV4)</p>'
            + (f'<p class="draft">{draft_note}</p>' if draft_note else '')]
    for part in PARTS:
        body.append(chapter_html((REPORT / part).resolve()))
    html = (f'<!DOCTYPE html><html lang="vi"><head><meta charset="utf-8"><base href="{REPORT.as_uri()}/">'
            f'<style>{CSS}</style><title>ClickFlow report</title></head><body>{"".join(body)}</body></html>')
    html_path = REPORT / 'build' / 'report.html'
    html_path.parent.mkdir(exist_ok=True)
    html_path.write_text(html, encoding='utf-8')
    exe = browser or next((b for b in BROWSERS if Path(b).exists() or shutil.which(b)), None)
    if not exe:
        raise SystemExit('Không tìm thấy Edge/Chrome để in PDF; mở report/build/report.html và in bằng tay')
    subprocess.run([exe, '--headless=new', '--disable-gpu', '--no-pdf-header-footer',
                    f'--print-to-pdf={out}', html_path.as_uri()], check=True, timeout=180)
    return html_path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', type=Path, default=REPORT / 'ClickFlow_report.pdf')
    parser.add_argument('--browser')
    parser.add_argument('--draft-note', default='', help='dòng cảnh báo bản nháp trên trang bìa')
    args = parser.parse_args()
    print(build(args.out.resolve(), args.browser, args.draft_note), '->', args.out)


if __name__ == '__main__':
    main()
