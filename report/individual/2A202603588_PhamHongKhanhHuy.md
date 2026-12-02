# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Phạm Hồng Khánh Huy
- MSSV: 2A202603588
- Lớp: L3L4
- Repo bài nộp: [Điền khi nộp]
- Commit được nộp: [Điền sau khi commit bản đã review]
- Môi trường chạy: Windows 11, Python 3.12.10, pytest 8.4.2.

## 2. Cách thực nghiệm

M1 đọc lịch sử vận đơn từ WAL và đối chiếu với snapshot. M2 kiểm tra tính nguyên tử của hai lần ghi và định tuyến sự kiện outbox theo vận đơn. M3 nạp bộ sự kiện CDC có sẵn vào broker cục bộ, rồi chạy bốn lượt độc lập với hai kiểu sink. M4 đo WAL giữ lại khi connector tạm dừng. M5 thử bốn schema theo các quy tắc BACKWARD của đề. Các lượt chạy dùng engine mô phỏng cục bộ với SQLite, broker và registry của Lab.

## 3. Kết quả và bằng chứng

[Mã triển khai](../../lab/src/template.py) · [Log core](../../lab/results/pytest-core.txt) · [Log test biên và FROZEN](../../lab/results/pytest-edge.txt)

Core: **10 passed**. Test biên và FROZEN: **18 passed**. Checker: **FROZEN OK, 17/17**.

### M1 — Delete Visibility

Snapshot còn 9 vận đơn, vắng `LX-DEL-001`. Trạng thái `DELIVERY_FAILED` của `LX-HOP-001` đã bị thay thế trong snapshot. CDC ghi đủ chuỗi `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`. Với `LX-DEL-001`, CDC ghi một delete tại LSN 14 có `after=null` và một tombstone cùng key có `value=null`.

### M2 — Transactional Outbox

Lượt commit để lại 1 dòng trong bảng vận đơn và 1 dòng trong bảng outbox. Lượt tiêm lỗi ngay sau khi ghi vận đơn để lại 0 dòng ở cả hai bảng. Ba bản ghi dùng để thử router đi vào topic `logix.outbox.event.Shipment` với key `LX-OBX-PROOF`, cùng partition 2 và offsets 0, 1, 2. Header `event_id` lần lượt là `evt-proof-1`, `evt-proof-2`, `evt-proof-3`. Header `event_type` lần lượt là `ShipmentCREATED`, `ShipmentIN_TRANSIT`, `ShipmentCOD_COLLECTED`.

### M3 — Crash-and-Replay Proof

Các lượt crash dừng sau khi xử lý thông điệp thứ 4, trước khi commit offset. Lượt replay dùng lại broker, consumer group và sink của lượt bị gián đoạn.

| Lượt chạy | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Merge không crash | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge có replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append có replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Append không crash đã cao hơn merge chuẩn 7 dòng và 5.200.000 đồng do lưu lịch sử các lần ghi, gồm cập nhật và bản ghi retry, đồng thời bỏ qua delete. Replay làm append tăng thêm 4 dòng và 3.050.000 đồng so với append không crash. Merge sau replay khớp cả ba phép đo của lượt chuẩn.

### M4 — Replication Slot Hygiene

Sau 12 lần ghi nền khi connector tạm dừng, lag đo được là 50.918 byte và vượt ngưỡng 32.768 byte. Sau khi chạy lại connector và phát heartbeat, lag về 0 byte. Sau khi xóa slot và thu hồi WAL, lượng WAL giữ lại là 0 byte.

### M5 — Schema Evolution BACKWARD

| Schema thử | Kết quả | Chi tiết |
|---|---|---|
| v1 | Chấp nhận, đăng ký phiên bản 1 | Schema ban đầu |
| v2 | Chấp nhận, đăng ký phiên bản 2 | Trường mới có giá trị mặc định |
| v3 | Từ chối | `customs_clearance_code` là trường bắt buộc mới và thiếu giá trị mặc định |
| v4 | Từ chối | `cod_amount_vnd` đổi từ `int` sang `string` |

Registry còn đúng 2 phiên bản sau cả bốn lần thử. Stretch Docker/dbt là phần đọc tùy chọn của đề và chưa thực hiện.

## 4. Quyết định kỹ thuật để review

Consumer chỉ commit offset sau khi xử lý hết batch. Tombstone được tính khi xác định offset nhưng không ghi vào sink. Merge dùng khóa vận đơn và kiểm tra LSN của engine để replay không ghi đè trạng thái mới bằng sự kiện cũ hoặc khôi phục dòng đã xóa. Mô phỏng dùng lại sink trong cùng tiến trình sau khi tiêm lỗi, nên kết quả chứng minh hành vi replay trong phạm vi engine của Lab.

## 5. Khó khăn và cách xử lý

Python hệ thống thiếu pytest. Lần cài đầu gặp lỗi phân giải DNS trong sandbox. Lần chạy có quyền mở rộng cài thành công pytest 8.4.2 vào `.venv`. Hai bộ test sau đó chạy thành công bằng Python trong môi trường này.

## 6. Tự đánh giá và sử dụng AI

Codex hỗ trợ triển khai M1–M5, chạy kiểm tra và ghi lại số liệu đo được. [Học viên bổ sung phần đã tự chạy, đã review, giải thích được và tự đánh giá theo rubric.]

## 7. Tài liệu tham khảo

- [Hướng dẫn thực hành Lab 18](../../docs/student_guide.md)
- [Đề bài M1–M5](../../docs/exercises.md)
- [Engine mô phỏng của Lab](../../lab/src/pipeline_engine.py)

