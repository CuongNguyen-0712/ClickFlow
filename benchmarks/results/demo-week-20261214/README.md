# Kiểm chứng lại tuần 01–07/11/2019

Ngày 14/12/2026, mã nguồn `397baae`, Docker Desktop, Kafka KRaft 3 broker, 6 partition, RF 3, minISR 2. Topic `ecom.events.demo.20261214` bắt đầu rỗng. Các đường dẫn Delta và checkpoint dưới `s3a://lake/demo-20261214/` độc lập với Full.

1. Simulator đọc CSV gốc trên máy, phát 7 ngày theo thứ tự UTC, một worker, producer ×1000, không chèn lỗi. Ghi đè topic trong cấu hình riêng của producer và dùng cùng topic cho Spark. Kafka xác nhận 11.570.698 sự kiện trong 618,7 giây. Xem các dòng plan, done và summary trích trong `simulator.log`.
2. Sau khi phát xong, Spark Structured Streaming chạy AvailableNow, local[5], driver 2600 MiB, 8 shuffle partition, tối đa 500.000 offset mỗi lần. Từ 18:56:26 đến 19:25:01 UTC+7, gồm khởi động và dừng driver. Xem các sự kiện JSON trích từ log Spark trong `stream-driver.log`. Delta phiên bản 24 có 31 tệp đang hoạt động, 995.157.417 byte.
3. Lần kiểm tra đầu bị lặp tiền tố đường dẫn bảng trong manifest. Sau khi sửa đường dẫn, chỉ chạy lại bước kiểm tra từ 19:25:41 đến 19:30:47. Đọc CSV trên MinIO, giữ 7 ngày cùng các bản ghi có thời gian rỗng, chia tạm theo ngày rồi gọi `run_verification` cho từng ngày. Cả 63 truy vấn hoàn tất. Các tệp JSON ở đây trích hai kết quả đối soát và chẩn đoán, không kèm dữ liệu người dùng.
4. Từ gốc repo, chạy `python -m benchmarks.check_demo_week` để kiểm tra cả hai bộ bằng chứng với EDA. Hai CSV đối soát giống nhau. Không cộng số bản ghi của hai lần chạy.

Để tái lập, dùng môi trường trống riêng cho từng lượt. Lệnh `python run.py replay-week` dùng topic của cấu hình dự án. Khi đổi topic, cần áp dụng cùng cấu hình cho producer và Spark. Không dùng chung bảng hay checkpoint với lượt khác.
