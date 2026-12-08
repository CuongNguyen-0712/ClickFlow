# Review các giao diện ingestion — BIG-58

Ngày 08/12/2026; review kỹ thuật bằng mã nguồn, kiểm thử và bằng chứng chạy. Nội dung này không thay thế chữ ký duyệt của từng thành viên trong hợp đồng C4/C5.

## Phạm vi nguồn

- TV1: PR #13, `feat/simulator-v1`, commit `5647ebbb923041d1bd82e52adb82667f71b71c8f`.
- TV2: các PR BIG-22–BIG-31; nguồn hợp đồng C2/C3 và cấu hình Kafka.
- TV3: PR #4, `feature/BIG-35-spark-streaming-kafka-bronze`, commit `d069ac033a0e20865a0a065f2371c91bfed63c3c`, cùng C4/C5 đã có trên develop.
- TV4: cấu hình `run.py`, Prometheus, đường lake và các yêu cầu đối soát.

## TV1 ↔ TV2: phát lại và nạp

Simulator tạo ID BLAKE2b-128 từ tên file, số dòng và bytes dòng gốc. Vì vậy hai dòng có nội dung giống nhau vẫn có thể mang ID khác, còn phát lại cùng dòng giữ nguyên ID. Producer tiếp nhận payload bytes/key qua `send_raw`, phục vụ callback bằng poll và kết thúc bằng flush. Đã đối chiếu cách subclass KafkaSink sử dụng `_p`, delivered, failed, `stats()` và `flush(timeout)`; không đổi API mà PR TV1 đang gọi.

Đường HTTP kiểm tra toàn lô trước khi gửi. Lỗi 400 không đưa một phần lô vào Kafka; 202 đòi đủ acknowledgement; 503 có thể có kết quả gửi một phần hoặc chưa rõ. Bản mô tả C2 cũ dùng chữ nguyên tử dễ bị hiểu thành Kafka transaction, nên phần triển khai Collector làm rõ ý nghĩa này và giữ `event_id` cho downstream khử trùng.

Phát hiện trong review: confluent-kafka/librdkafka và aiokafka có thuật toán phân partition mặc định khác nhau. Chỉ dùng cùng key chưa đảm bảo hai đường nạp chọn cùng partition. BIG-26 đã thêm `murmur2_random` làm mặc định để khớp aiokafka, cùng kiểm thử hồi quy cho cấu hình.

Producer có registry Prometheus để xuất counters/histogram; simulator PR13 có registry riêng ở tiến trình cha và tổng hợp snapshot worker. Không ghi rằng histogram của producer tự xuất hiện ở cổng simulator: muốn xuất riêng dùng đúng producer.registry, còn bổ sung histogram vào luồng tổng hợp của TV1 là thay đổi khác.

## TV2 ↔ TV3: wire schema và bảng Delta

Đã đối chiếu đủ 12 tên trường C3 với `schemas.EVENT_COLUMNS`, các số nguyên signed 64 bit, UUID/null và timestamp có múi giờ. Ba khóa nullable vẫn bắt buộc có mặt. Kiểm thử C3 từ chối thiếu khóa, trường dư, số sai kiểu/ngoài miền, timestamp hoặc UUID sai. Các record tiêm lỗi qua đường raw cần được đối chiếu riêng với các luật Storage. Review thực tế phát hiện bộ phân loại ở ref TV3 nêu trên chưa áp dụng toàn bộ độ chặt của C3 mới: payload thiếu brand được chuẩn hóa thành null, và event_id rỗng có thể có error_reason=None. Cả hai đều bị JSON Schema C3 mới từ chối. Đây là gap giao diện cần TV3 điều chỉnh/duyệt, không phải bằng chứng mọi vi phạm C3 đã đi vào quarantine.

PR TV3 đọc Kafka value gốc thành chuỗi payload, bổ sung partition/offset, rồi phân loại trước khi ghi. `source_file` dùng trong kiểm tra dữ liệu và không được đưa vào 14 cột dữ liệu C4. C4 có thêm event_date; C5 có thêm ingest_date. Produced_at nullable ở Delta hiện hữu được giữ để tương thích dữ liệu cũ, mặc dù C3 mới yêu cầu giá trị lúc gửi.

Watermark một giờ không đủ để đảm bảo duy nhất cả bảng. Đã đọc sink TV3 dùng MERGE theo event_id cho bronze và theo partition+offset cho quarantine, thay vì blind append mỗi lần retry. Review không tự sửa hoặc merge các PR Storage đang mở.

## TV3 ↔ TV4: số đo, vận hành và bằng chứng

Broker health/quorum/listener, acknowledgement producer và đối soát ID là các lớp kiểm tra khác nhau. Chỉ so tổng dòng có thể bỏ sót một ID thiếu và một ID thừa bù nhau. Các runner TV2 giữ tập ID kỳ vọng, tập ID quan sát, missing/duplicates/unexpected, high-watermark và vị trí đã đọc; checkpoint và đường Delta riêng cho từng phép đo.

`src/monitoring/reconcile.py` trên develop vẫn là phần của task BIG-46 do TV4 phụ trách. Các audit độc lập trong thí nghiệm TV2 không được mô tả thành việc task đó đã hoàn tất. Probe Delta hữu hạn của bộ benchmark là đường đo riêng trên dữ liệu C3 hợp lệ, không thay thế kiểm chứng đầy đủ luật chất lượng và khử trùng của pipeline sản xuất.

Phát hiện vận hành đã sửa trong BIG-23: Kafka có thể xác nhận tạo topic trước khi metadata đã đọc được ở client. Cần retry có hạn cho trạng thái metadata chưa sẵn sàng; lỗi khác hoặc drift phải thất bại rõ ràng. Việc xóa topic để né lỗi không phải phương án khắc phục.

## Tái hiện gap C3 trên nhánh Storage hiện tại

Đã kiểm tra lại trên ref tích lũy PR12 `6089b4fa452eab705ec4a2bce6900492cd6b6907` và BIG36 `c763e2f038fae73d7333c93ddf94186acd2bb6f0`. Cả hai bộ phân loại vẫn chấp nhận hai trường hợp dưới đây. Nhánh streaming gọi classify_records/UDF rồi đưa record có error_reason=null qua dedup/MERGE; không có lớp kiểm tra đủ khóa hoặc ID không rỗng bổ sung.

```python
import json
from src.storage.quality_rules import classify_payload

base = {"event_time": "2019-11-01T00:00:00Z", "event_type": "view", "product_id": 1,
        "category_id": 2053013553056579841, "category_code": None, "brand": None,
        "price": 1, "user_id": 42, "user_session": None, "event_id": "row-1",
        "source_file": "2019-Nov.csv", "produced_at": "2026-12-08T08:00:00Z"}
missing = dict(base)
del missing["brand"]
normalized, reason = classify_payload(json.dumps(missing))
assert reason is None and json.loads(normalized)["brand"] is None
assert classify_payload(json.dumps({**base, "event_id": ""}))[1] is None
```

Đây là khoảng lệch khi nâng hợp đồng C3 ở BIG-25; các ref TV3 nói trên vẫn dựa vào C3 cũ chỉ bắt buộc chín khóa. Review đã kiểm tra hàm và đường gọi; không thực thi ghi Spark để tạo một bằng chứng runtime giả. [Nguồn hàm ở ref PR12](https://github.com/CuongNguyen-0712/ClickFlow/blob/6089b4fa452eab705ec4a2bce6900492cd6b6907/src/storage/quality_rules.py) cho phép đối chiếu trước khi TV3 cập nhật.

## Phân loại kết luận

| Nội dung | Kết luận review |
|---|---|
| API Simulator → Producer | Đã đọc caller/subclass; giữ chữ ký đang được PR TV1 dùng |
| C2 lỗi từng lô và 503 | Làm rõ kiểm tra nguyên lô so với kết quả delivery chưa rõ |
| Key và partition | Đã sửa khác biệt mặc định Murmur2/CRC32; thêm regression test |
| C3 → C4/C5 | Đã đối chiếu tên/kiểu/null/metadata/khóa; còn gap strict-C3: thiếu brand hoặc event_id rỗng được parser TV3 chấp nhận |
| Tạo topic và metadata | Đã bổ sung chờ có hạn; smoke tạo/rerun thực tế |
| Bảo đảm toàn pipeline | Cần đọc kết quả chạy và đúng đường đo; không suy từ riêng cờ idempotence |
| Chữ ký thành viên / chạy bốn máy | Chưa có bằng chứng; giữ nguyên approval trong hợp đồng |

Bản tích hợp trung gian đã chạy 69 test ở commit `464dd96`; kết quả cuối và các kiểm tra runtime được bổ sung khi bộ PR được kiểm tra xong. Đây là mốc có mã nguồn cụ thể, không phải khẳng định 69 test ở từng nhánh độc lập.

## Kiểm thử Kafka/Collector thật

Sau khi dựng image Collector với sáu phụ thuộc runtime đã ghim, đã chạy `tests/integration/ingestion_boundary_checks.py` trên cụm kiểm thử riêng. Bằng chứng máy đọc: [ingestion_runtime_checks.json](ingestion_runtime_checks.json).

- Ba sự kiện trực tiếp và ba sự kiện HTTP đều được xác nhận/đọc lại đủ, không thiếu/trùng/ngoài dự kiến.
- `category_id=2053013553056579841` và user_id 19 chữ số giữ nguyên số nguyên; brand UTF-8 giữ nguyên.
- Cùng user_id chọn cùng partition qua hai client: user_id 42 → partition 4, user_id 7 → partition 3, user_id 1234567890123456789 → partition 2 ở topic 6 partition.
- Một lô có phần tử sai và một lô rỗng đều trả 400; tổng offset không đổi ở cả hai ca.
- Collector delivered metric tăng 3, độc lập với 3 sự kiện gửi trực tiếp. Health vẫn 200.

Chạy từ repo đã tích hợp BIG-26/BIG-28 và có Kafka/Collector riêng đang chạy:

```powershell
python -m tests.integration.ingestion_boundary_checks --api-url http://127.0.0.1:8000 --bootstrap-servers localhost:29092,localhost:29093,localhost:29094 --topic ecom.events.raw --output report/ingestion_runtime_checks.json
```

Bộ tích hợp ở mốc cục bộ b540312 chạy 147 test đạt và git diff --check sạch. Mốc này gồm các bản vá production, S3 Sink, Dockerfile, E1/E4a và code ma trận E2; số liệu E2 được chốt riêng sau lần chạy mới. Không coi kết quả fake-broker unit test thay cho kiểm thử mạng ở trên.
