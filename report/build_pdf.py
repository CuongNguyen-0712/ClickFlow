"""Build the A4 report with uv run --with markdown --with pymupdf python report/build_pdf.py."""
import argparse
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

import markdown
import pymupdf

REPORT = Path(__file__).resolve().parent
PARTS = [
    'ch01_introduction.md', 'ch02_kafka.md', 'ch02_data_lake_delta.md',
    'ch03_data.md', 'ch04_ingestion.md', 'ch04_storage.md', 'ch05_setup.md',
    'ch06_experiments.md', 'ch07_demo.md', 'ch08_discussion.md', 'ch09_conclusion.md',
    'appendix_kafka_contracts.md', 'references_storage.md', '../docs/contribution.md',
    '../docs/ai_usage.md',
]
BROWSERS = ['C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe',
            'C:/Program Files/Google/Chrome/Application/chrome.exe', 'google-chrome', 'chromium', 'msedge']
CSS = """
@page {size:A4; margin:15mm 16mm 17mm;
 @bottom-left {content:"CLICKFLOW     /     BIG DATA                                      2026";font:8pt Arial;color:#436277}
 @bottom-right {content:counter(page);font:bold 9pt Arial;color:#125969}}
@page:first {@bottom-left{content:none}@bottom-right{content:none}}
body {margin:0; font:10.5pt/1.36 'Segoe UI',Arial,sans-serif;color:#172d3b}
h1 {break-before:page; font-size:20pt; color:#10394b;border-bottom:2pt solid #117378;padding-bottom:9pt;margin:0 0 15pt}
h2 {font-size:13pt;color:#096265;margin:11pt 0 5pt}
h3 {font-size:12pt;margin:12pt 0 4pt}
h1,h2,h3,thead{break-after:avoid}
p,ul,ol {margin:5pt 0;orphans:2;widows:2}
li{margin-bottom:4pt}
ul,ol{padding-left:19pt}
table {border-collapse:collapse;width:100%;font-size:8.8pt;margin:9pt 0;line-height:1.34}
th,td {padding:3pt 4pt;vertical-align:top;overflow-wrap:anywhere;border-bottom:.5pt solid #bbd1d2}
th:first-child{min-width:30pt}th{background:#125969;color:white;text-align:left}
tr:nth-child(even){background:#eff6f6}
tr,figure,pre{break-inside:avoid}
code {font:9pt Consolas,monospace;overflow-wrap:anywhere;color:#204963}
pre {background:#eef4f6;padding:8pt;white-space:pre-wrap}
a{color:#08626a;text-decoration:none;overflow-wrap:anywhere}
figure {margin:12pt 0;text-align:center}
img{max-width:100%;max-height:80mm}
figcaption{font-size:9pt;color:#36596b;font-style:italic}
h1[id^=chuong-4],h1[id^=chuong-5],h1[id^=chuong-6],h1[id^=chuong-2],h1[id^=chuong-3],h1[id^=chuong-8],h1[id^=khai-bao],h1[id^=tai-lieu]{break-before:auto;margin-top:18pt;break-after:avoid}
header{border-top:6pt solid #0c666a;padding-top:18pt}
header strong{letter-spacing:2pt;color:#08626a}
header h1{break-before:avoid;font-size:50pt;border:0;margin:36mm 0 0;padding:0}
header h2{font-size:21pt;line-height:1.35;max-width:145mm;margin:0 0 21mm}
header p{font-size:12pt}header p:first-of-type{margin-bottom:16pt}
header footer{margin-top:23mm;border-top:1pt solid #abc4c7;padding-top:10pt}
nav a{display:flex;font-size:10pt;justify-content:space-between;padding:3pt 0;border-bottom:1px solid #d4e4e6}
*{-webkit-print-color-adjust:exact}
"""
COVER = """
<header><strong>BÁO CÁO GIỮA KỲ &nbsp; / &nbsp; NHẬP MÔN DỮ LIỆU LỚN</strong>
<h1>ClickFlow</h1>
<h2>Thu nhận và lưu trữ luồng sự kiện thương mại điện tử</h2>
<p>Lớp học phần</p>
<p>Thơ Trần &nbsp; · &nbsp; Nguồn dữ liệu và mô phỏng</p>
<p>Tiến An &nbsp; · &nbsp; Kafka và tiếp nhận sự kiện</p>
<p>Thanh Trúc &nbsp; · &nbsp; Spark và Delta Lake</p>
<p>Nguyễn Quốc Cường &nbsp; · &nbsp; Hạ tầng và kiểm chứng</p>
<footer>Hệ thống xử lý luồng trên Kafka, Spark Structured Streaming và MinIO<br>
Dữ liệu hành vi tháng 11/2019 &nbsp; · &nbsp; Báo cáo ngày 12/12/2026</footer></header>
<h1>Tóm tắt</h1>
<p>Trong thương mại điện tử, một sự kiện bị mất hoặc ghi hai lần có thể làm sai kết quả phân tích hành vi. ClickFlow giải quyết bài toán đưa luồng sự kiện từ Kafka vào kho dữ liệu có thể truy vấn và đối soát theo ngày. Nhóm dùng bộ mô phỏng để phát lại các lượt xem, thêm vào giỏ và mua hàng qua producer hoặc API. Spark Structured Streaming kiểm tra dữ liệu, loại bản trùng và ghi hai bảng Delta trên MinIO. Kafka Connect lưu thêm bản sao JSON nén để truy vết.</p>
<p>Nhóm đã khảo sát 67.501.979 dòng nguồn của tháng 11/2019. Trong tuần đầu, cả 11.570.698 sự kiện đều khớp sau khi khôi phục từ checkpoint. Khi chèn lỗi, hệ thống cách ly đúng 11.654 bản hỏng và giữ một bản cho mỗi ID trong 11.543 trường hợp trùng. Bộ đếm Spark ghi thừa 405 lượt trong ba ngày. Đối chiếu log giao nhận với dữ liệu đã ghi giúp phân biệt sai lệch giám sát với mất dữ liệu. Các phép đo trên một máy cũng cho thấy tăng số worker chưa cải thiện ổn định thông lượng ghi.</p>
<h2>Mục lục</h2>
"""


EVIDENCE = [
    "benchmarks/results/eda-2019-Nov.json",
    "benchmarks/results/e6-20261212/accounting.csv",
    "benchmarks/results/e6-20261212/minio-listing.json",
    "benchmarks/results/consolidated/ingestion_runs_summary.csv",
]
SOURCE_REVISION = "df8303192a487de95daeb0d276f911b693411d9f"


def source_link(match):
    target, label = match.groups()
    file, _, anchor = target.partition("#")
    path = (REPORT / file).resolve().relative_to(REPORT.parent).as_posix()
    if path in EVIDENCE:
        return f"{label} (tệp đính kèm <code>{Path(path).name}</code>)"
    if file == "references_storage.md" and anchor:
        return f'<a href="#{anchor}">{label}</a>'
    if file == "ch06_experiments.md":
        return f'<a href="#chuong-6-thuc-nghiem-va-ket-qua">{label}</a>'
    url = f"https://github.com/CuongNguyen-0712/ClickFlow/blob/{SOURCE_REVISION}/{path}"
    return f'<a href="{url}">{label}</a>'


def render_part(part):
    text = (REPORT / part).read_text(encoding="utf8")
    html = markdown.markdown(text, extensions=['tables', 'fenced_code', 'sane_lists', 'toc'])
    html = re.sub(r'<p><img alt="([^"]*)" src="([^"]+)" /></p>',
                  r'<figure><img src="\2"><figcaption>\1</figcaption></figure>', html)
    return re.sub(r'<a href="(?!https?://|#)([^"]+)">(.+?)</a>', source_link, html, flags=re.S)


def add_class_field(page):
    label = page.search_for("Lớp học phần")[0]
    field = pymupdf.Widget()
    field.field_type = pymupdf.PDF_WIDGET_TYPE_TEXT
    field.field_name = "lop_hoc_phan"
    field.field_label = "Lớp học phần"
    field.rect = pymupdf.Rect(label.x1 + 12, label.y0 - 2, 430, label.y1 + 1)
    field.text_fontsize = 12
    field.text_color = (0.09, 0.18, 0.23)
    field.fill_color = (0.94, 0.97, 0.97)
    page.add_widget(field)


def build(out, browser):
    exe = browser or next((b for b in BROWSERS if Path(b).exists() or shutil.which(b)), None)
    if not exe:
        raise SystemExit('Cần cài Edge hoặc Chrome để in PDF')
    body = ''.join(render_part(part) for part in PARTS)
    body = body.replace('src="', f'src="{REPORT.as_uri()}/')
    headings = re.findall(r'<h1 id="([^"]+)">([^<]+)</h1>', body)
    folder = REPORT / 'build'
    folder.mkdir(exist_ok=True)
    source = folder / 'report.html'
    pages = [''] * len(headings)
    with tempfile.TemporaryDirectory() as profile:
        for attempt in range(2):
            links = ''.join(f'<a href="#{anchor}">{title}<b>{number}</b></a>'
                            for (anchor, title), number in zip(headings, pages))
            source.write_text(f'<!DOCTYPE html><html lang="vi"><meta charset="utf-8">'
                              f'<title>ClickFlow</title>'
                              f'<style>{CSS}</style><body>{COVER}<nav>{links}</nav>{body}</body></html>',
                              encoding='utf8')
            pdf = folder / f'print-{attempt}.pdf'
            subprocess.run([exe, '--headless=new', '--disable-gpu', '--no-pdf-header-footer',
                            f'--user-data-dir={profile}', f'--print-to-pdf={pdf}', source.as_uri()],
                           check=True, timeout=150)
            with pymupdf.open(pdf) as doc:
                titles = [title for _, title in headings]
                starts = [' '.join(page.get_text().split()) for page in doc]
                pages = [next(i for i, text in enumerate(starts, 1) if title[:22] in text and i > 2)
                         for title in titles]
                if attempt:
                    add_class_field(doc[0])
                    doc.set_toc([[1, title, page] for title, page in zip(titles, pages)])
                    for name in EVIDENCE:
                        path = REPORT.parent / name
                        doc.embfile_add(path.name, path.read_bytes(), filename=path.name)
                    doc.save(out, garbage=4, deflate=True)
                    print(out, len(doc), pages)
    return source


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', type=Path, default=REPORT / 'ClickFlow_report.pdf')
    parser.add_argument('--browser')
    args = parser.parse_args()
    build(args.out.resolve(), args.browser)
