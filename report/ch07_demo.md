# Chương 7. Trình diễn và kiểm chứng

## 7.1. Kịch bản trình diễn

Trong phút đầu, mở Kafka UI và kiểm tra topic, số partition và số bản sao. Tiếp theo, phát sự kiện theo thời gian và quan sát tốc độ nhận của Kafka cùng tốc độ ghi Bronze. Nếu tốc độ ghi thấp hơn trong nhiều batch, lượng dữ liệu chờ sẽ tăng. Đối chiếu thời gian batch với chu kỳ trigger để xác định nơi phát sinh độ trễ.

Hai phút tiếp theo tập trung vào phục hồi. Dùng đoạn ghi hình E4a để quan sát số broker từ ba xuống hai rồi trở lại ba. Kết quả đọc lại 30.000 ID ở chương 6 cho biết dữ liệu có được bảo toàn. Sau đó kiểm tra các bảng Delta trên MinIO và chạy đối soát. Kết thúc bằng việc giải thích chênh lệch giữa bộ đếm Spark và dữ liệu thực tế trong E6.

## 7.2. Quan sát hệ thống

![Hình 7.1. Grafana khi phát trực tiếp vào Kafka trong lần kiểm tra ngày 11/12/2026](figures/ch07_grafana_during_replay.jpg)

![Hình 7.2. Kafka UI ghi nhận trạng thái cụm trong kiểm tra ngày 08/12/2026](../docs/kafka-ui-20261208.png)

Hai hình được chụp trong các lần vận hành riêng. Trong lần kiểm tra Grafana, simulator gửi trực tiếp vào Kafka và S3 Sink tạm dừng. Hai panel HTTP và lag theo consumer group vì vậy không phát sinh mẫu đo. Spark theo dõi offset trong checkpoint.

## 7.3. Kết quả `make verify`

Bảng 7.1. Hai lượt ngày 11 và 14/12/2026 cho kết quả giống nhau trên từng ngày. Bảng ghi số dòng của một lượt. Nguồn gồm hai tệp `reconcile.csv` trong `benchmarks/results/demo-week-20261211/` và `demo-week-20261214/`.

| event_date | rows_source | rows_bronze | rows_quarantine | duplicates_dropped | match |
|---|---:|---:|---:|---:|---|
| 2019-11-01 | 1.445.360 | 1.445.360 | 0 | 0 | true |
| 2019-11-02 | 1.555.538 | 1.555.538 | 0 | 0 | true |
| 2019-11-03 | 1.567.774 | 1.567.774 | 0 | 0 | true |
| 2019-11-04 | 1.793.128 | 1.793.128 | 0 | 0 | true |
| 2019-11-05 | 1.717.244 | 1.717.244 | 0 | 0 | true |
| 2019-11-06 | 1.694.821 | 1.694.821 | 0 | 0 | true |
| 2019-11-07 | 1.796.833 | 1.796.833 | 0 | 0 | true |
| **Tổng** | **11.570.698** | **11.570.698** | **0** | **0** | **7/7** |

Ngày 11/12, Spark khôi phục từ checkpoint sau khi thiếu RAM. Ngày 14/12, nhóm chạy lại trên topic và bảng riêng. Lần kiểm tra đầu gặp lỗi lặp tên thư mục trong đường dẫn Delta. Sau khi sửa manifest, cả 63 truy vấn hoàn tất trong 5 phút 06 giây mà không cần phát lại dữ liệu.

Với dữ liệu sạch, mỗi ngày có số dòng nguồn bằng số dòng Bronze. Truy vấn còn kiểm tra tính duy nhất của ID, offset của bản ghi lỗi và bằng chứng về bản đến muộn. Trường hợp thiếu bằng chứng trả về `match=false`. Tệp [audit manifest](../benchmarks/results/demo-week-20261214/audit-manifest.json) ghi số đếm dùng trong lượt ngày 14/12.

![Hình 7.3. Grafana trong lượt kiểm tra độc lập ngày 01/11 có khoảng gián đoạn do thiếu bộ nhớ](figures/ch07_grafana_full_run.jpg)

## 7.4. Kiểm tra phân vùng trên MinIO

Hình 7.4. Trích [danh sách đối tượng lấy từ API S3 của MinIO](../benchmarks/results/e6-20261212/minio-listing.json) ngày 12/12/2026. Các thư mục kỹ thuật nhận diện luồng được lược bớt.

```text
lake/e6-20261212/bronze/events/
    _delta_log
    event_date=2019-11-01
    event_date=2019-11-02
    event_date=2019-11-03
    event_date=2019-11-04
    event_date=2019-11-05
    event_date=2019-11-06
    event_date=2019-11-07
lake/e6-20261212/quarantine/events/
    _delta_log
    ingest_date=2026-12-12
```

Bronze có bảy phân vùng theo ngày sự kiện. Quarantine có một phân vùng theo ngày tiếp nhận vì cả bảy ngày lịch sử được phát lại trong cùng ngày thực nghiệm. Khi đối soát lỗi theo ngày nguồn, cần nối bản ghi với manifest qua định danh lưu trong payload hoặc bằng chứng offset.
