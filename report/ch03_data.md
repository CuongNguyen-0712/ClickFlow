# Chương 3. Dữ liệu và yêu cầu

## 3.1. Nguồn dữ liệu và đơn vị quan sát

ClickFlow sử dụng tệp `2019-Nov.csv` thuộc bộ [eCommerce behavior data from multi category store](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store) do Michael Kechinov công bố trên Kaggle, dữ liệu do REES46 cung cấp. Khi sử dụng lại, cần giữ thông tin nguồn và kiểm tra điều kiện sử dụng trên trang dữ liệu. Mỗi dòng ghi một hành động trên một sản phẩm. Một phiên có thể chứa nhiều lượt xem và nhiều sản phẩm được mua, nên đếm dòng mua chỉ cho biết số sự kiện mua.

PyArrow đọc tuần tự toàn bộ **9.006.762.395 byte** theo khối 16 MiB. Lần quét giữ các trường ở dạng chuỗi để bảo toàn mã định danh, đếm ô trống trước khi ép kiểu và nhóm theo thời gian UTC. Tổng theo ngày, giờ và loại hành động đều bằng **67.501.979**. Tệp [thống kê nguồn](../benchmarks/results/eda-2019-Nov.json) lưu từng nhóm đếm.

## 3.2. Phân bố hành vi và dữ liệu thiếu

Bảng 3.1. Cơ cấu sự kiện trong tháng 11/2019.

| Hành động | Số sự kiện | Tỷ trọng |
|---|---:|---:|
| view | 63.556.110 | 94,15% |
| cart | 3.028.930 | 4,49% |
| purchase | 916.939 | 1,36% |

Lượt xem chiếm phần lớn lưu lượng. Tỷ trọng mua theo sự kiện chưa cho biết tỷ lệ chuyển đổi người dùng. Muốn tính chỉ số đó cần xác định tập người dùng, phiên và cửa sổ chuyển đổi.

Bảng 3.2. Chín trường của hợp đồng C1. Ô trống được đếm trực tiếp trong CSV.

| Trường | Ý nghĩa | Ô trống | Tỷ lệ |
|---|---|---:|---:|
| `event_time` | Thời điểm UTC | 0 | 0% |
| `event_type` | Hành động | 0 | 0% |
| `product_id` | Mã sản phẩm | 0 | 0% |
| `category_id` | Mã danh mục | 0 | 0% |
| `category_code` | Đường dẫn danh mục | 21.898.171 | 32,44% |
| `brand` | Thương hiệu | 9.218.235 | 13,66% |
| `price` | Giá sản phẩm | 0 | 0% |
| `user_id` | Mã người dùng | 0 | 0% |
| `user_session` | Mã phiên | 10 | < 0,001% |

Nếu bắt buộc có mã danh mục dạng chữ, hệ thống sẽ loại gần một phần ba dữ liệu. Vì vậy C1 cho phép thiếu `category_code`, `brand` và `user_session`. Mười dòng thiếu phiên vẫn có giá trị cho thống kê theo sản phẩm, song cần xử lý riêng khi phân tích phiên.

## 3.3. Tải theo thời gian và phạm vi kiểm thử

![Hình 3.1. Số sự kiện theo ngày và giờ UTC trong CSV tháng 11](figures/ch03_volume.png)

Ngày 16/11 có 6.502.957 sự kiện, gấp 4,50 lần ngày 01/11. Riêng ba ngày 15–17/11 có 19.118.750 sự kiện, tương đương 28,32% cả tháng. Tổng theo giờ lớn nhất ở 16 giờ UTC với 4.511.068 sự kiện. Các đỉnh này mô tả phân bố tải của dữ liệu lịch sử. Tốc độ Kafka nhận thực tế còn phụ thuộc hệ số phát và giới hạn máy.

| Mức | Số dòng nguồn | Mục đích |
|---|---:|---|
| Mẫu | 100.000 | Kiểm tra schema và lặp phép đo với đầu vào cố định |
| Dev ngày 01/11 | 1.445.360 | Kiểm tra tích hợp và đối soát độc lập |
| **Nghiệm thu 01–07/11** | **11.570.698** | Đối soát từng ngày từ CSV qua Kafka đến Delta |
| EDA ngày 01–30/11 | 67.501.979 | Thống kê phân bố và nhận diện ngày cao điểm |

Tuần đầu chiếm 17,14% số dòng và bao gồm cả ngày thường lẫn cuối tuần. Khoảng này cho phép kiểm tra ranh giới ngày UTC và phục hồi qua nhiều phân vùng trong giới hạn bộ nhớ của máy. Ba ngày cao điểm 15–17/11 nằm ngoài phạm vi nghiệm thu.

## 3.4. Từ dữ liệu lịch sử đến luồng sự kiện

Simulator rút ngắn khoảng cách giữa hai sự kiện theo hệ số tốc độ. Ví dụ, hai lượt xem cách nhau 60 giây trong CSV sẽ cách nhau khoảng 0,6 giây ở ×100 nếu máy theo kịp. Khi đặt tốc độ bằng 0, giới hạn số sự kiện mỗi giây điều tiết tải. Lượt Demo dùng một tiến trình phát tuần tự để ngày sau không đẩy watermark vượt quá dữ liệu ngày trước.

Một dòng phát lại giữ cùng `event_id` nhờ hàm BLAKE2b-128 trên tên tệp, số dòng và nội dung gốc. Trường `event_time` phục vụ phân vùng, còn `produced_at` ghi thời điểm phát. Chênh lệch với `ingested_at` cho biết độ trễ đến đầu micro-batch. Dùng thời gian lịch sử để tính độ trễ sẽ cộng cả khoảng cách nhiều năm giữa thu thập và thực nghiệm.

Trong E6, bộ chèn lỗi dùng seed 42, thêm bản hỏng và bản trùng với xác suất khoảng 0,1% cho mỗi nhóm. Manifest lưu ID và lý do lỗi dự kiến. Đối chiếu theo ID giúp phát hiện cả trường hợp một bản ghi bị mất trong khi một bản khác bị nhân đôi khiến tổng số dòng vẫn khớp.

## 3.5. Theo dấu một sự kiện từ CSV đến bảng Delta

Dòng vật lý thứ ba trong `2019-Nov.csv`, tính cả tiêu đề, ghi một lượt xem máy may. Đoạn dưới giữ nguyên thứ tự chín trường C1.

```csv
2019-11-01 00:00:00 UTC,view,5000088,2053013566100866035,appliances.sewing_machine,janome,293.65,530496790,8e5f4f83-366c-4f70-860e-ca7417414283
```

Khi phát lại, simulator tạo ID từ tên tệp, vị trí và nội dung dòng. Tính lại bằng hàm `event_id` trong `src/sources/simulator.py` cho kết quả `01d82fb8340162719a0070b45ff2f23b`. ID này cũng xuất hiện trong kết quả truy vấn `events_for_day` của lượt Demo. Bảng 3.3 liệt kê các trường được truy vấn từ phiên bản 49 của Bronze.

| Thuộc tính | Giá trị đọc lại | Cách kiểm tra |
|---|---|---|
| Ngày và giờ sự kiện | 2019-11-01 00:00:00 UTC | Thuộc phân vùng event_date=2019-11-01 |
| Hành động và sản phẩm | view, 5000088 | Khớp hai trường gốc |
| Mã danh mục | 2053013566100866035 | Giữ đủ 19 chữ số |
| Người dùng và giá | 530496790, 293.65 | Khớp giá trị nguồn |
| produced_at | 2026-12-11 13:46:47.224 UTC | Thời điểm phát lại |
| ingested_at | 2026-12-11 13:46:50.238 UTC | Thời điểm bắt đầu batch |

Với sự kiện này, chênh lệch giữa hai mốc đo là 3,014 giây. Đây là một quan sát đơn lẻ. Trên toàn bộ ngày 01/11, trung vị đạt 248,648 giây và p95 đạt 391,110 giây trong lượt phát tăng tốc. Độ trễ tích lũy khi Spark ghi chậm hơn tốc độ phát giải thích vì sao cần quan sát cả phân bố.

Nguồn đối chiếu là [báo cáo xác minh ngày 01/11](../benchmarks/results/demo-week-20261211/verify-2019-11-01.json) và [truy vấn Spark SQL](../queries/sample_queries.sql).

## 3.6. Giao diện bàn giao cho giai đoạn sau

| Đầu ra | Định dạng và khóa truy xuất | Người sử dụng |
|---|---|---|
| `raw/ecom.events.raw/` | JSON gzip theo giờ tiếp nhận UTC | Vận hành kiểm tra thông điệp đã đến Kafka |
| `bronze/events/` | Delta, phân vùng event_date, định danh event_id | Processing đọc theo ngày sự kiện |
| `quarantine/events/` | Delta, phân vùng ingest_date, giữ payload và lý do | Nhóm chất lượng truy vết bằng partition và offset |
| Báo cáo verify | CSV sáu cột và JSON chẩn đoán | Người nhận kiểm tra ngày, số dòng và kết quả đối soát |

Người nhận cần lưu đường dẫn, ngày sự kiện và phiên bản Delta cùng kết quả tính toán. Nếu truy vấn lại đúng phiên bản, kết quả của lần kiểm tra có thể được so sánh ngay cả khi luồng đã ghi thêm dữ liệu.
