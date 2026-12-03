# TDM2421 MQTT Server & Signal Tracking Dashboard

Bộ Docker Compose tự host MQTT Broker (Mosquitto) và server theo dõi tín hiệu mất/khôi phục cho các module TDM2421.

## Kiến trúc & Cổng

- **Mosquitto MQTT Broker** — cổng public `10002` (mặc định xác thực `pilot` / `pilot123`, cấu hình trong `.env`)
- **Signal Tracker + Web Dashboard** — cổng public `10003` (giao diện web theo dõi realtime theo múi giờ `UTC+7`)
- **Topic theo dõi mặc định:**
  - `p3000m/c2/+/tx` — luồng MAVLink C2 realtime (`250 ms` watcher phát hiện gián đoạn tức thời)
  - `p3000m/c2/+/event/+` — sự kiện vòng đời xác nhận từ thiết bị (`QoS 1, retain=1`):
    - `.../event/boot`: báo cáo khởi động kèm `boot_id`, `reset_reason`, IP 4G, RSSI, GPS; tự động phân biệt **Bật nguồn đầu chuyến (`FLIGHT_BOOT`)** (nghỉ `&ge; 120s` + `POWERON`) với **Reboot lỗi giữa chuyến (`REBOOT`)** (`< 120s` hoặc mã reset bất thường `PANIC`, `TASK_WDT`, `BROWNOUT`, `SW_RESET`, ...)
    - `.../event/outage`: báo cáo chính xác mốc mất sóng & khôi phục mạng 4G (`SIGNAL_LOSS`), lý do rớt (`drop_reason`), RSSI lúc mất/khôi phục và tọa độ GPS
    - `.../event/ip`: báo cáo đổi địa chỉ IP 4G (`IP_CHANGE`: `old_ip -> new_ip`, `live_change` / `after_outage` / `reconnect_change`), luôn lưu thành bản ghi riêng độc lập với sự kiện mất sóng
    - `.../event/hb`: gói nhịp tim nhẹ mỗi `10s` khi không có luồng C2 (hỗ trợ test độc lập trên bàn không cần cắm Flight Controller)
- **Ngưỡng phát hiện mất tín hiệu C2 mặc định:** `250 ms` (`0.25s`), kiểm tra mỗi `20 ms` bằng đồng hồ monotonic; ngưỡng kết thúc chuyến bay mặc định `120s` (`FLIGHT_END_TIMEOUT_SEC`)
- **Lưu trữ bền vững trong `./data/`:**
  - `data/tracker.db` (SQLite WAL: trạng thái thiết bị, chuyến bay `flights`, sự kiện mất sóng/reboot/đổi IP `outages`, chống trùng gói `QoS 1` `device_event_receipts`, chuỗi tần số 1s `rate_samples`)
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
   `http://103.253.20.32:10003`
5. Trên Web Dashboard của TDM2421 (`http://192.168.4.1`), cấu hình (đã đặt sẵn làm mặc định trong firmware):
   - **MQTT host:** `103.253.20.32`
   - **MQTT port:** `10002`
   - **Username / Password:** khớp với `.env` (mặc định `pilot` / `pilot123`)

## Kiểm tra log & trạng thái

```bash
docker compose logs -f
```
