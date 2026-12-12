# Đóng góp thành viên

| Thành viên | Vai trò | Thư mục sở hữu | Jira label |
|---|---|---|---|
| Thơ Trần | Sources | `src/sources/`, `data/`, `notebooks/` | `tv1` |
| Tiến An | Ingestion | `src/ingestion/`, `docker/connect/`, `configs/kafka_topics.yaml` | `tv2` |
| Thanh Trúc | Storage | `src/storage/`, `contracts/bronze_*.yaml`, `queries/` | `tv3` |
| Nguyễn Quốc Cường | Nhóm trưởng, hạ tầng, giám sát | `docker-compose.yml`, `src/monitoring/`, `benchmarks/`, `.github/` | `tv4` |

Lịch sử đóng góp chi tiết: commit/PR trên GitHub mang key `BIG-*`, xem trên từng issue Jira.

## Pull request theo thành viên

Sinh từ `gh pr list --state all` ngày 11/12/2026, gán theo tác giả PR trên GitHub. Mỗi thành viên kiểm tra phần của mình, bổ sung việc không qua PR (review, EDA, video, thuyết trình) ở mục cuối.

### TV1 Thơ Trần (`@Therchannn`)

| PR | Nội dung | Trạng thái |
|---|---|---|
| [#13](https://github.com/CuongNguyen-0712/ClickFlow/pull/13) | Feat/simulator v1 | merged |
| [#32](https://github.com/CuongNguyen-0712/ClickFlow/pull/32) | Demo load 01–07/11 (verify 7/7) + E1 chính thức 13 cấu hình × 3 lần | merged (vào `main`, đồng bộ sang `develop` ở #33) |

### TV2 Tiến An (`@quynhtien1977`)

| PR | Nội dung | Trạng thái |
|---|---|---|
| [#14](https://github.com/CuongNguyen-0712/ClickFlow/pull/14) | BIG-23: Create Kafka topics and verify configuration on repeat | merged |
| [#15](https://github.com/CuongNguyen-0712/ClickFlow/pull/15) | BIG-25: Finalize Kafka event contract C3 | merged |
| [#16](https://github.com/CuongNguyen-0712/ClickFlow/pull/16) | BIG-26: Add idempotent producer and delivery metrics | merged |
| [#17](https://github.com/CuongNguyen-0712/ClickFlow/pull/17) | BIG-24: Add native Kafka baseline with measured results | merged |
| [#18](https://github.com/CuongNguyen-0712/ClickFlow/pull/18) | BIG-53: Document Kafka, ingestion design and experiment evidence | merged |
| [#19](https://github.com/CuongNguyen-0712/ClickFlow/pull/19) | BIG-27: benchmark the producer matrix with exact delivery audits | merged |
| [#20](https://github.com/CuongNguyen-0712/ClickFlow/pull/20) | BIG-58: Add Kafka/schema appendix and ingestion boundary review | merged |
| [#21](https://github.com/CuongNguyen-0712/ClickFlow/pull/21) | BIG-22: Gate Kafka UI on healthy KRaft brokers and record smoke evidence | merged |
| [#22](https://github.com/CuongNguyen-0712/ClickFlow/pull/22) | BIG-28: Implement Collector API with Kafka acknowledgements | merged |
| [#23](https://github.com/CuongNguyen-0712/ClickFlow/pull/23) | BIG-30: audit broker failover with live load and exact Delta reconciliation | merged |
| [#24](https://github.com/CuongNguyen-0712/ClickFlow/pull/24) | BIG-31: measure partition and worker scaling with a full verified matrix | merged |
| [#25](https://github.com/CuongNguyen-0712/ClickFlow/pull/25) | BIG-29: Register idempotent S3 Sink and verify real MinIO readback | merged |

### TV3 Thanh Trúc (`@gnasche-tntt`)

| PR | Nội dung | Trạng thái |
|---|---|---|
| [#2](https://github.com/CuongNguyen-0712/ClickFlow/pull/2) | feat(spark): [BIG-33] read 100k sample data with schema and write to bronze layer | merged |
| [#3](https://github.com/CuongNguyen-0712/ClickFlow/pull/3) | feat(contract): big 34 contract bronze quarantine | merged |
| [#4](https://github.com/CuongNguyen-0712/ClickFlow/pull/4) | feature(stream): big 35 spark streaming kafka bronze | merged |
| [#5](https://github.com/CuongNguyen-0712/ClickFlow/pull/5) | feature(storage): big 36 quality rules and tests | merged |
| [#6](https://github.com/CuongNguyen-0712/ClickFlow/pull/6) | feature(stream): big 37 deduplicate within watermark | merged |
| [#7](https://github.com/CuongNguyen-0712/ClickFlow/pull/7) | feature(storage): big 38 delta maintenance optimize vacuum | merged |
| [#8](https://github.com/CuongNguyen-0712/ClickFlow/pull/8) | feature(sql): big 39 verify and sample queries | merged |
| [#9](https://github.com/CuongNguyen-0712/ClickFlow/pull/9) | feature(benchmark): big 40 e3 latency benchmark | merged |
| [#10](https://github.com/CuongNguyen-0712/ClickFlow/pull/10) | feature(benchmark): big 41 spark failover checkpoin | merged |
| [#11](https://github.com/CuongNguyen-0712/ClickFlow/pull/11) | feature(benchmark): big 42 e5 storage benchmark | merged |
| [#12](https://github.com/CuongNguyen-0712/ClickFlow/pull/12) | feature(report): big 54 chapter report storage tv3 | merged |

### TV4 Nguyễn Quốc Cường (`@CuongNguyen-0712`)

| PR | Nội dung | Trạng thái |
|---|---|---|
| [#1](https://github.com/CuongNguyen-0712/ClickFlow/pull/1) | BIG-44: finalize contract C2 (Collector API) for review | merged |
| [#26](https://github.com/CuongNguyen-0712/ClickFlow/pull/26) | BIG-46: forward audit manifest through make verify | chờ review |
| [#27](https://github.com/CuongNguyen-0712/ClickFlow/pull/27) | BIG-47: add Grafana "Ingestion health" dashboard | chờ review |
| [#28](https://github.com/CuongNguyen-0712/ClickFlow/pull/28) | BIG-48: shared ingestion_runs table, mean per config and charts | chờ review |
| [#29](https://github.com/CuongNguyen-0712/ClickFlow/pull/29) | BIG-51: runbook troubleshooting and architecture diagram | chờ review |
| [#30](https://github.com/CuongNguyen-0712/ClickFlow/pull/30) | BIG-65, BIG-55: report conventions, chapter files and TV4 drafts | chờ review |

## Việc ngoài PR (mỗi người tự điền)

| Thành viên | Việc | Bằng chứng |
|---|---|---|
| TV1 | EDA `notebooks/01_eda.ipynb`, video demo (BIG-57) | |
| TV2 | | |
| TV3 | | |
| TV4 | Điều phối Jira, review/merge PR, ghép báo cáo | |

