# Bài tập 1: Real-Time Multi-Stream Vehicle Counting System

## Mục tiêu

- Xây dựng một hệ thống xử lý dữ liệu thời gian thực (real-time streaming) cho bài toán đếm và giám sát phương tiện, sử dụng Kafka – Spark – Airflow – Streamlit (hoặc Flask).
Hệ thống phải có khả năng:
- Nhận dữ liệu video từ nhiều nguồn (từ 2 video offline trở lên) và gửi vào Kafka server.
- Đọc dữ liệu streaming từ Kafka bằng Spark Structured Streaming.
- Áp dụng pandas_udf trong Spark để thực hiện tác vụ đếm xe theo thời gian thực, dựa trên mô hình YOLO đã được huấn luyện sẵn.
- Lưu kết quả xử lý vào cơ sở dữ liệu (PostgreSQL hoặc hệ quản trị khác tùy chọn).
- Trực quan hóa kết quả theo thời gian thực trên web app (Streamlit hoặc Flask).
- Sử dụng Apache Airflow để điều phối toàn bộ vòng đời của hệ thống (khởi động – giám sát – dừng - dọn dẹp).
