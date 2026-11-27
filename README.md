# TDM2421 MQTT Server & Signal Tracking Dashboard

Bộ Docker Compose tự host MQTT Broker (Mosquitto) và server theo dõi tín hiệu mất/khôi phục cho các module TDM2421.

## Kiến trúc & Cổng

- **Mosquitto MQTT Broker** — cổng public `10002` (mặc định xác thực `pilot` / `pilot123`, cấu hình trong `.env`)
- **Signal Tracker + Web Dashboard** — cổng public `10003` (giao diện web theo dõi realtime theo múi giờ `UTC+7`)
- **Topic theo dõi mặc định:** `p3000m/c2/+/tx` (phân tách tự động theo từng Remote ID)
- **Ngưỡng phát hiện mất tín hiệu mặc định:** `250 ms` (`0.25s`), kiểm tra mỗi `20 ms` bằng đồng hồ monotonic
- **Lưu trữ bền vững trong `./data/`:**
  - `data/tracker.db` (SQLite WAL: trạng thái thiết bị, lịch sử mất/khôi phục `outages`, chuỗi tần số 1s `rate_samples`)
  - `data/events.log` (file log dạng text có rotate)
  - `data/events.jsonl` (file log JSON Lines có rotate)

## Triển khai trên VPS

1. Mở firewall trên VPS cho TCP `10002` và `10003`.
2. Kiểm tra/chỉnh sửa file `.env` nếu muốn đổi user/pass MQTT:
   ```bash
   cd mqtt_tracker
   cp -n .env.example .env
   ```
3. Khởi chạy bằng Docker Compose:
   ```bash
   docker compose up -d --build
   ```
4. Mở trình duyệt truy cập Web Dashboard:
   `http://<IP_VPS>:10003`
5. Trên Web Dashboard của TDM2421 (`http://192.168.4.1`), cấu hình:
   - **MQTT host:** `<IP_VPS>`
   - **MQTT port:** `10002`
   - **Username / Password:** khớp với `.env` (mặc định `pilot` / `pilot123`)

## Kiểm tra log & trạng thái

```bash
docker compose logs -f
```
