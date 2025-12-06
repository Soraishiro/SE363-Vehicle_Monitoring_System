# Real-Time Multi-Stream Vehicle Counting System

Hệ thống xử lý dữ liệu thời gian thực cho bài toán đếm và giám sát phương tiện sử dụng Kafka – Spark – Airflow – Streamlit với mô hình YOLO.

## Phát biểu bài toán

Xây dựng hệ thống giám sát giao thông thông minh có khả năng xử lý đồng thời nhiều luồng video thời gian thực để phát hiện, phân loại và đếm phương tiện giao thông. Hệ thống cần đảm bảo độ trễ thấp, khả năng mở rộng cao và cung cấp giao diện trực quan hóa dữ liệu tức thời.

**Mục tiêu:**

- Đếm chính xác số lượng phương tiện theo từng loại (xe máy, ô tô, xe tải, xe buýt).
- Giám sát mật độ giao thông theo thời gian thực.
- Lưu trữ lịch sử dữ liệu để phục vụ phân tích thống kê.

**Input/Output:**

- **Input:** Các luồng video (RTSP/File) từ camera giám sát giao thông.
- **Output:** Dashboard hiển thị số lượng xe theo thời gian thực, biểu đồ mật độ giao thông và dữ liệu thống kê được lưu trữ trong cơ sở dữ liệu.

## Tổng quan hệ thống

### Kiến trúc

```md
[Video Sources] → [Kafka Producer] → [Kafka] → [Spark Streaming + YOLO] → [PostgreSQL] → [Streamlit Dashboard]
↑
[Airflow Orchestration]
```

### Các thành phần chính

1. **Video Producer**: Đọc video từ nhiều nguồn và gửi frames vào Kafka
2. **Spark Consumer**: Xử lý streaming với YOLO pandas_udf để đếm xe
3. **PostgreSQL**: Lưu trữ kết quả phân tích
4. **Streamlit Dashboard**: Trực quan hóa thời gian thực
5. **Airflow DAG**: Điều phối toàn bộ vòng đời hệ thống

## Cài đặt và chạy

### Bước 1: Khởi động hệ thống

```bash
# Build lại image với dependencies mới
docker-compose build

# Khởi động tất cả services
docker-compose up -d
```

### Bước 2: Chạy hệ thống

1. **Truy cập Airflow UI**: <http://localhost:8080> (airflow/airflow)
2. **Kích hoạt DAG**: `vehicle_counting_realtime_system`
3. **Trigger DAG** để bắt đầu hệ thống
4. **Xem dashboard**: <http://localhost:8502>

## Kết quả

### Yêu cầu: Xử lý đa luồng thời gian thực

**Triển khai:**

- Kafka producer đọc và xử lý nhiều luồng video đồng thời.
- Mỗi luồng video là một nguồn độc lập được đẩy vào topic `vehicle-frames` của Kafka.
- Spark Structured Streaming tiêu thụ và xử lý song song các khung hình.

**Bằng chứng:**

- Xử lý thành công 118 file video.
- Dashboard hiển thị nhiều nguồn video theo thời gian thực, không mất khung hình.

### Yêu cầu: Phát hiện phương tiện dựa trên YOLO

**Triển khai:**

- Tích hợp mô hình YOLOv11 Nano để phát hiện 4 loại phương tiện (Ô tô, Xe máy, Xe buýt, Xe tải).
- Sử dụng `pandas_udf` cho suy luận phân tán, lọc theo ngưỡng tin cậy (mặc định 0.5).

**Bằng chứng:**

- Kết quả phát hiện lưu trong bảng `vehicle_detections` với số lượng, loại, hộp giới hạn và độ tin cậy.
- Dashboard trực quan hóa hộp giới hạn và phân phối loại phương tiện.

### Yêu cầu: Apache Kafka cho luồng dữ liệu

**Triển khai:**

- Kafka broker chạy trên cổng 9092, với topic `vehicle-frames`.
- Thông điệp JSON chứa `video_source`, `frame_id`, `timestamp`, `frame_data` (base64), `width`, `height`.
- Producer sử dụng batching và nén để tăng hiệu quả.

**Bằng chứng:**

- Kafka đệm khung hình hiệu quả, không mất dữ liệu dù consumer tạm dừng.
- Hỗ trợ xử lý áp lực ngược qua `maxOffsetsPerTrigger`.

### Yêu cầu: Apache Spark Structured Streaming

**Triển khai:**

- Cụm Spark 3.5.0 (1 Master + 1 Worker) sử dụng Kafka source.
- Xử lý micro-batch với khoảng thời gian kích hoạt 10 giây.
- Sử dụng checkpointing để chịu lỗi (`/tmp/spark-checkpoint`).

**Bằng chứng:**

- `streaming_consumer.py` xử lý khung hình theo lô thành công.
- Spark UI hiển thị truy vấn streaming đang hoạt động.
- Cơ sở dữ liệu liên tục nhận bản ghi mới.

### Yêu cầu: Điều phối bằng Apache Airflow

**Triển khai:**

- DAG `vehicle_counting_realtime_system` với các tác vụ: kiểm tra điều kiện tiên quyết, tải mô hình YOLO, thiết lập Kafka topic, khởi động producer/consumer, giám sát, và dọn dẹp hệ thống.

**Bằng chứng:**

- DAG chạy thành công toàn diện.
- Tất cả các tác vụ có trạng thái xanh trên Airflow UI.
- Log xác nhận trình tự tác vụ và xử lý lỗi.

### Yêu cầu 6: Lưu trữ PostgreSQL

**Triển khai:**

- Cơ sở dữ liệu: `vehicle_counting`.
- Bảng: `vehicle_detections` với các trường: `id`, `video_source`, `frame_timestamp`, `vehicle_count`, `vehicle_types` (JSONB), `detection_confidence`, `bbox_data` (JSONB), `processing_timestamp`.

**Bằng chứng:**

- Dashboard truy vấn hàng ngàn bản ghi phát hiện.
- Dữ liệu được duy trì qua các lần khởi động lại hệ thống.
- Chỉ mục trên `frame_timestamp` giúp truy vấn nhanh.

### Yêu cầu 7: Dashboard Streamlit

**Triển khai:**

- Ứng dụng Streamlit chạy trên cổng 8502.
- Ba phần chính:
    1. **Chỉ số & Đánh giá**: Biểu đồ thời gian thực, phân tích độ trễ, phân phối độ tin cậy.
    2. **Bảng kết quả**: Bảng lọc được của tất cả các phát hiện.
    3. **Demo trực quan**: Trình xem hộp giới hạn tương tác.

**Bằng chứng:**

- Dashboard có thể truy cập tại `http://localhost:8502`.
- Khả năng tự động làm mới để giám sát thời gian thực.
- Giao diện người dùng đáp ứng với biểu đồ Plotly và bảng dữ liệu.

---
