# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Nguyễn Đình Minh
- MSSV: 2A202603898
- Lớp: L3
- Repo bài nộp: `K5-L3L4-Track2-DAY18-NguyenDinhMinh-2A202603898-Data-Pipelines`
- Commit được nộp: c38c61417c6254b0b56ecc01e1d75e5d81929650
- Môi trường: Python 3.11.3, pytest 8.4.2, Windows 10 Home 10.0.19045 (Git Bash để lưu log)

## 2. Tóm tắt cách làm

Hoàn thành đủ 7 TODO của 5 milestone trong `lab/src/template.py`, không sửa engine, dữ liệu hay test (`check_frozen.py`: **FROZEN OK 17/17**).

Luồng dữ liệu mô phỏng: OLTP `SourceDatabase` (SQLite) ghi WAL → replication slot đọc WAL thành envelope Debezium (`op`, `before`, `after`, `lsn`) + tombstone → `LocalKafkaBroker` (partition theo key) → consumer at-least-once ghi vào `CodSinkTable` (merge hoặc append). Song song: transactional outbox ghi đơn hàng và sự kiện trong cùng transaction rồi route theo `aggregateid`; schema registry cục bộ kiểm BACKWARD.

M3 dùng bốn lượt đối chứng (merge không crash / merge có replay / append không crash / append có replay), mỗi lượt dùng broker và sink mới để không rò trạng thái.

**Giới hạn mô phỏng:** WAL, slot, Kafka và registry đều là bảng SQLite/dict trong bộ nhớ. Không có Postgres logical decoding, Debezium, Kafka thật; partition = md5(key) % 6; registry chỉ kiểm tập luật BACKWARD giản lược. Kết quả chứng minh logic, không thay cho vận hành cụm thật.

## 3. Kết quả và bằng chứng

- Code: [../../lab/src/template.py](../../lab/src/template.py)
- Log: [../../lab/results/pytest-core.txt](../../lab/results/pytest-core.txt) — `10 passed`; [../../lab/results/pytest-edge.txt](../../lab/results/pytest-edge.txt) — `18 passed`
- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -q` và `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q`

### M1 — Delete Visibility

Lệnh kiểm: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` → 2 passed.

Tạo slot `logix_m1_slot` **trước** khi nạp seed, đưa LX-HOP-001 qua `IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`, rồi hard-delete LX-DEL-001.

| Luồng đọc | Quan sát |
|---|---|
| Nightly batch | 9 vận đơn (LX-1001…LX-1008, LX-HOP-001); **không có LX-DEL-001**; LX-HOP-001 chỉ còn `COD_COLLECTED`, mất `DELIVERY_FAILED` |
| CDC | LX-HOP-001: `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`; 1 event `op='d'` (LSN 14, `after=None`, `before.shipment_id=LX-DEL-001`); 1 tombstone (`value=None`) |

Batch chỉ chụp trạng thái hiện tại nên mất cả lần xóa lẫn trạng thái trung gian; CDC đọc log nên giữ đủ lịch sử. Tombstone được lọc (`value is None`) trước khi truy cập `value["op"]` để không lỗi.

### M2 — Transactional Outbox

Lệnh kiểm: `-k m2` → 3 passed.

- `write_order_and_outbox_atomic`: cả `insert_shipment` và `insert_outbox_event` nằm trong một `with db.transaction():`. Engine tái dùng transaction đang mở (cờ `_in_tx`), nên hai lần ghi cùng commit/rollback.
- Ghi thành công: 1 dòng `cod_shipments` + 1 dòng `outbox_events` với `aggregateid=LX-OBX-01`.
- Tiêm lỗi (`fail_after_order=True`): `RuntimeError` sau khi ghi đơn, **cả hai bảng rỗng** → không còn dual write.
- `route_outbox_event`: topic `logix.outbox.event.Shipment`, key = `aggregateid`, value = payload đã parse JSON, headers `event_id`/`event_type`. Ba sự kiện của LX-KEY-99 vào cùng một partition, đúng thứ tự CREATED → IN_TRANSIT → COD_COLLECTED.

### M3 — Crash-and-Replay Proof

Lệnh kiểm: `-k m3` → 2 passed; edge tests (crash tại 2 và 8, tombstone-only, append control) cũng pass.

Consumer ghi sink **trước**, commit offset (`offset + 1` mỗi partition) **sau** cả batch. Khi `processed == crash_after_n` thì ném `SimulatedCrashError` trước commit → các message đã ghi sẽ bị đọc lại. Tombstone không ghi sink nhưng vẫn được đếm và commit offset.

Kết quả với `crash_after_n=4`:

| Lượt | Sink | Crash | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---|---|---:|---:|---|
| 1. Golden | merge | không | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge replay | merge | có | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3. Append baseline | append | không | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append replay | append | có | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Phân tích:

- **Merge sau replay khớp golden** (`merge_matches_golden=True`): upsert theo `shipment_id` có guard LSN, nên ghi lại 4 message cũ không đổi kết quả; delete watermark chặn hồi sinh LX-2003.
- **Sai số do kiểu sink append** (lượt 3 so với lượt 1): kể cả không crash, append cho 12 dòng thay vì 5 — mỗi `c`/`u` là một dòng mới và `d` không xóa được gì.
- **Sai số tăng thêm do replay** (lượt 4 so với lượt 3): `replay_extra_rows = 16 − 12 = 4`, đúng bằng 4 message đã ghi sink nhưng chưa commit offset; tổng COD tăng 3.050.000.

Tách lượt 3 khỏi lượt 4 cho thấy append vốn đã sai, và replay làm sai thêm một lượng đo được.

### M4 — Replication Slot Hygiene

Lệnh kiểm: `-k m4` → 1 passed.

| Bước | Kết quả |
|---|---|
| Pause connector + 12 noise write (bảng ngoài publication) | lag **50.918 byte** > 32.768 → `alert_triggered=True` |
| Phục hồi A: resume + heartbeat | lag = **0** |
| Phục hồi B: drop slot + reclaim WAL | retained WAL = **0** |

50.918 ≈ 12 × 4.096 byte noise + metadata mỗi dòng WAL. Heartbeat dùng khi vẫn cần luồng CDC: nó ghi vào bảng trong publication nên slot tiến qua phần WAL không liên quan. Drop slot chỉ dùng khi bỏ hẳn luồng CDC, vì connector sẽ mất vị trí và phải snapshot lại.

### M5 — Schema Evolution BACKWARD

Lệnh kiểm: `-k m5` → 2 passed.

| Schema | Kết quả | Version | Lý do |
|---|---|---|---|
| v1 | chấp nhận | 1 | chưa có schema trước, đăng ký baseline |
| v2 | chấp nhận | 2 | thêm `cod_fee_vnd` có `default: 0` |
| v3 | từ chối | None | `customs_clearance_code`: field bắt buộc mới không có default |
| v4 | từ chối | None | `cod_amount_vnd`: đổi type `int → string` |

Registry chỉ có 2 version sau 4 lần thử — version chỉ tăng khi schema được chấp nhận. v4 được so với v2 (bản mới nhất được chấp nhận). Bộ kiểm này là tập luật giản lược của lab, không bao gồm xóa field, type promotion (int → long), union hay alias của Avro thật.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Bỏ qua; không đọc `docs/references/docker`.

## 4. Quyết định kỹ thuật

**Ghi sink trước, commit offset sau, và chỉ commit khi cả batch xong.**

- Đầu vào: 14 message (6 `c`, 6 `u`, 1 `d`, 1 tombstone) theo thứ tự LSN. Đầu ra: sink + offset đã commit.
- Đánh đổi: nếu commit trước khi ghi, crash sẽ **mất** dữ liệu (at-most-once); ghi trước rồi commit thì crash chỉ gây **trùng** (at-least-once). Trùng sửa được bằng sink idempotent (merge + LSN guard), còn mất thì không khôi phục được — nên chọn at-least-once.
- Commit theo batch đơn giản nhưng replay nhiều hơn so với commit từng message; với 14 message không đáng kể.
- Production vs mô phỏng: Kafka thật commit theo consumer group và có rebalance; exactly-once cần transaction Kafka hoặc sink idempotent như ở đây. Engine chỉ có một consumer, không có rebalance.

## 5. Khó khăn và cách xử lý

- **Transaction lồng nhau ở M2:** `insert_shipment` và `insert_outbox_event` tự mở transaction. Đọc `SourceDatabase.transaction()` thấy nó tái dùng transaction đang mở, nên bọc ngoài bằng một `with db.transaction():` là đủ. Kiểm lại bằng lượt tiêm lỗi: cả hai bảng rỗng.
- **Trạng thái seed của LX-HOP-001 là `CREATED`**, không phải `IN_TRANSIT` như comment TODO gợi ý, nên cập nhật ba bước `IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`.
- **Tombstone trong consumer:** test biên yêu cầu batch chỉ có tombstone trả về `processed == 1` và vẫn commit offset, nên tombstone được đếm và ghi nhận offset dù không ghi sink.

## 6. Tự đánh giá và sử dụng AI

| Tiêu chí | Điểm tối đa | Tự đánh giá |
|---|---:|---|
| M1 Delete Visibility | 15 | Đạt — test + bằng chứng ở trên |
| M2 Transactional Outbox | 20 | Đạt |
| M3 Crash-and-Replay | 35 | Đạt cả hai tiêu chí bắt buộc |
| M4 Slot Hygiene | 15 | Đạt |
| M5 Schema BACKWARD | 15 | Đạt |

Chưa làm: phần tham khảo Docker/dbt

**Sử dụng AI:** Dùng Claude Code (Claude Opus 5.5) để đọc repo, lập kế hoạch, viết code cho cả 7 TODO, chạy test/lưu log và **soạn bản nháp báo cáo này**. Số liệu trong báo cáo lấy từ các lượt chạy thật trong `lab/results` và output của chương trình, không chỉnh tay. Kiểm chứng: chạy `check_frozen.py`, autograder, edge tests và smoke `python lab/src/template.py` sau mỗi milestone.

## 7. Tài liệu tham khảo

- Tài liệu trong repo: `docs/student_guide.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md`, `lab/src/pipeline_engine.py`.
- Không dùng nguồn ngoài khác.
