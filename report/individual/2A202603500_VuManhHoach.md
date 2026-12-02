# Báo cáo cá nhân — Lab 18: Data Pipelines

## 1. Thông tin

- Họ và tên: Vũ Mạnh Hoạch.
- MSSV: 2A202603500.
- Khóa và nội dung bài: K5, L3/L4, Track2, Day18 theo repo đề bài.
- Repo: https://github.com/vumanhhoach2003/K5-L3L4-Track2-DAY18-VuManhHoach-2A202603500-Data-Pipelines
- Phiên bản bài làm: commit chứa báo cáo này cùng code và log trong `lab/results`. Xem mã commit bằng `git log -1 --oneline` sau khi commit.
- Môi trường kiểm tra: Windows, Python 3.11.18, pytest 8.4.2; dùng Python trong `.venv`.
- Công cụ hỗ trợ: ChatGPT/Codex hỗ trợ hướng dẫn, triển khai code, chạy kiểm tra và soạn bản báo cáo này. Các số liệu bên dưới lấy từ chương trình chạy thật trong workspace, không phải số liệu tự điền để khớp đề.

## 2. Tóm tắt cách làm

Trong bài này, em sử dụng bộ mô phỏng LogiX-VN được cấp để tìm hiểu cách dữ liệu đi từ hệ thống nguồn tới sink. M1 so sánh việc lấy trạng thái hiện tại bằng batch với việc đọc lịch sử thay đổi bằng CDC. M2 ghi đơn hàng và outbox trong cùng transaction, sau đó định tuyến sự kiện theo loại đối tượng và mã vận đơn. M3 mô phỏng consumer bị crash sau khi ghi sink nhưng chưa commit offset, rồi đọc lại các thông điệp chưa commit.

M3 có bốn lượt chạy độc lập: merge không crash, merge có crash/replay, append không crash và append có crash/replay. Mỗi lượt dùng broker và sink mới; riêng lần replay tiếp tục dùng broker, sink và group ID của lượt bị crash. M4 kiểm tra WAL khi connector bị dừng và hai cách phục hồi. M5 kiểm tra schema mới trước khi đăng ký vào registry.

Code được hoàn thiện trong [template.py](../../lab/src/template.py). Engine, raw-data, test và manifest FROZEN được giữ nguyên. Bài chạy bằng Python và SQLite trong RAM; WAL, Kafka, replication slot và schema registry đều là mô phỏng. Kết quả này chưa chứng minh một hệ thống PostgreSQL/Kafka/Debezium thật đã được triển khai.

## 3. Kết quả và bằng chứng

Các tệp bằng chứng:

- [pytest-core.txt](../../lab/results/pytest-core.txt): kiểm tra M1–M5.
- [pytest-edge.txt](../../lab/results/pytest-edge.txt): edge cases và FROZEN.
- [pytest-all.txt](../../lab/results/pytest-all.txt): toàn bộ test trong `lab/tests`.
- [frozen.txt](../../lab/results/frozen.txt): kiểm tra các file được bảo vệ.
- [smoke.txt](../../lab/results/smoke.txt): đầu ra smoke runner.
- [milestone-results.json](../../lab/results/milestone-results.json): số liệu M1, M3, M4, M5, phiên bản môi trường và SHA-256 của code được chạy.

Các lệnh được thực hiện từ root repo bằng `.venv\Scripts\python.exe`:

```powershell
.\.venv\Scripts\python.exe lab/tools/check_frozen.py
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests -q
.\.venv\Scripts\python.exe lab/src/template.py
```

### M1 — Delete Visibility

Hàm `run_delete_visibility_drill` tạo replication slot tại LSN 0 trước khi nạp dữ liệu. Sau đó vận đơn `LX-HOP-001` được cập nhật qua các trạng thái và vận đơn `LX-DEL-001` bị xóa cứng.

Kết quả batch còn 9 vận đơn. `batch_saw_delete=False` và `batch_saw_intermediate_failed=False`. Luồng CDC có 1 sự kiện delete và 1 tombstone của vận đơn bị xóa. Lịch sử của `LX-HOP-001` là:

```text
CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED
```

Qua kết quả này, em hiểu rằng một lần batch chỉ thấy dữ liệu còn tồn tại và trạng thái cuối cùng. Nó không tự cho biết dòng đã biến mất do bị xóa, cũng không giữ các trạng thái đã bị ghi đè. CDC đọc lịch sử thay đổi nên vẫn thấy trạng thái giao thất bại và sự kiện xóa. Tombstone có `value=None`, vì vậy code kiểm tra kiểu dữ liệu trước khi đọc nội dung sự kiện.

Hai test M1 nằm trong log core và đều đạt.

### M2 — Transactional Outbox

Hàm `write_order_and_outbox_atomic` dùng `with db.transaction()` để ghi đơn hàng và outbox trong cùng transaction. Khi `fail_after_order=True`, chương trình ném `RuntimeError` sau khi ghi đơn hàng nhưng trước khi ghi outbox. Lỗi được để thoát ra khỏi khối transaction để engine rollback.

Ba test M2 xác nhận trường hợp thành công có dữ liệu ở cả hai bảng; trường hợp lỗi có 0 đơn hàng và 0 outbox event. Router tạo topic `logix.outbox.event.Shipment`, dùng `aggregateid` làm Kafka key, parse payload JSON và truyền `event_id`, `event_type` qua headers. Các sự kiện cùng một vận đơn đi vào cùng partition và giữ thứ tự trong bài kiểm tra.

Điểm chính của outbox là tránh trường hợp dữ liệu nghiệp vụ đã ghi thành công nhưng sự kiện chưa được ghi. Transaction này bảo đảm tính nguyên tử ở database nguồn; nó không có nghĩa thao tác ghi nguồn và xử lý downstream cùng nằm trong một transaction phân tán.

### M3 — Crash-and-Replay Proof

Consumer xử lý thông điệp theo thứ tự từ `poll_ordered_by_lsn`. Với merge, các operation `c/u/r` gọi upsert và `d` gọi delete; với append, `c/u/r` thêm dòng và `d` được bỏ qua. Tombstone không ghi vào sink nhưng vẫn được đếm và được commit offset khi batch hoàn tất.

Offset tiếp theo của từng partition chỉ được commit sau khi xử lý hết batch. Khi crash sau thông điệp thứ 4, code ném `SimulatedCrashError` trước bước commit. Lần chạy lại vì vậy đọc lại thông điệp từ các offset cũ.

Kết quả thực tế với `crash_after_n=4`:

| Lượt đối chứng | Số dòng | Tổng COD (đồng) |
|---|---:|---:|
| Merge không crash — golden | 5 | 2.650.000 |
| Merge có crash/replay | 5 | 2.650.000 |
| Append không crash — baseline | 12 | 7.850.000 |
| Append có crash/replay | 16 | 10.900.000 |

SHA-256 của golden và merge sau replay cùng bằng:

```text
f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56
```

SHA-256 của append không crash:

```text
36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9
```

SHA-256 của append sau replay:

```text
dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b
```

Kết quả trả về có `merge_matches_golden=True`, `append_corrupted=True` và `replay_extra_rows=4`. Replay làm append tăng `16 - 12 = 4` dòng và tăng `10.900.000 - 7.850.000 = 3.050.000` đồng. Không thể lấy chênh lệch giữa 16 dòng append và 5 dòng golden để quy hết cho replay, vì append không crash vốn đã có 12 dòng do lưu cả các phiên bản cập nhật và không xóa dòng cũ.

Merge khớp golden vì upsert theo `shipment_id` không tạo thêm dòng khi đọc lại. Engine còn có LSN guard để sự kiện cũ không ghi đè trạng thái mới và delete watermark để tránh làm sống lại dòng đã bị xóa bởi sự kiện cũ hoặc bằng LSN xóa. Đây là xử lý an toàn khi nhận lặp trên mô hình at-least-once; không phải bằng chứng của cơ chế exactly-once phân tán.

Hai test M3 đạt. Edge cases còn kiểm tra crash tại vị trí 2 và 8, tombstone-only batch, sự kiện cũ và delete watermark; các test đều đạt.

### M4 — Replication Slot Hygiene

Hàm `run_slot_hygiene_drill` tạo slot, pause connector rồi sinh 12 noise writes, mỗi write được cấu hình 4.096 byte. Lần đo lưu trong JSON cho kết quả:

| Chỉ số | Kết quả |
|---|---:|
| Lag khi connector bị pause | 50.918 byte |
| Ngưỡng cảnh báo | 32.768 byte |
| Cảnh báo | True |
| Lag sau resume và heartbeat | 0 byte |
| WAL giữ lại sau drop slot và reclaim | 0 byte |

Em rút ra rằng dừng connector không đồng nghĩa nguồn dừng ghi dữ liệu. Slot chưa tiến lên sẽ làm WAL cần giữ lại tăng. Trong mô phỏng, resume và heartbeat giúp slot cập nhật vị trí; nếu ngừng lượt CDC lâu dài thì drop slot và reclaim giải phóng phần WAL giữ lại. Drop slot làm mất vị trí theo dõi của lượt CDC đó nên cần cân nhắc cách khởi tạo lại khi triển khai thật.

Số byte đo được là kết quả của lần chạy đã lưu, không được hard-code vào hàm. Test M4 đạt.

### M5 — Schema Evolution BACKWARD

Hàm `check_schema_evolution_backward` lấy schema mới nhất theo subject, đối chiếu field theo tên, thu thập trường gây lỗi và chỉ gọi `register_raw` nếu schema tương thích.

| Schema | Kết quả | Version đăng ký / lý do |
|---|---|---|
| v1 | Chấp nhận | Version 1 |
| v2 | Chấp nhận | Version 2; thêm `cod_fee_vnd` có default 0 |
| v3 | Từ chối | `customs_clearance_code` là trường bắt buộc mới, không có default |
| v4 | Từ chối | `cod_amount_vnd` đổi từ `int` sang `string` |

Sau cả bốn lần thử, registry chỉ có 2 version. v3 bị từ chối nên v4 vẫn được so với v2. Code kiểm tra sự tồn tại của khóa `default`, không kiểm tra giá trị có truthy hay không, vì số 0 vẫn là default hợp lệ. Hai test M5 đạt. Bộ quy tắc này là BACKWARD giản lược của lab, chưa bao phủ toàn bộ quy tắc của các hệ schema production.

### S1 — Phân tích cấu hình Docker và dbt

Phần này dựa trên việc đọc các file được cấp trong `docs/references/docker`; chưa khởi chạy Docker hoặc vận hành các dịch vụ thật.

Trong `docker-compose.yml`, PostgreSQL được cấu hình `wal_level=logical`, có giới hạn số WAL sender và replication slot, cùng `max_slot_wal_keep_size=2GB`. Kafka được cấu hình KRaft với node có hai vai trò broker/controller và không có service ZooKeeper. Các phiên bản image trong file là cấu hình tham khảo của đề, không phải các phiên bản đã được nghiệm thu trong lần làm này.

Trong connector JSON, `topic.prefix=logix`, `plugin.name=pgoutput`, slot là `logix_cod_slot` và publication là `logix_pub`. Publication xác định dữ liệu được phát qua logical replication, còn slot theo dõi vị trí đọc; hai khái niệm này không thay thế nhau. `tombstones.on.delete=true` bật tombstone. Heartbeat có interval 30.000 ms và action query ghi vào bảng heartbeat; `signal.data.collection=public.debezium_signal` chỉ ra bảng nhận tín hiệu, còn chunk size snapshot tăng dần là 1.024.

Outbox Event Router dùng `aggregateid` làm key, `aggregatetype` để định tuyến topic và predicate giới hạn transform vào topic outbox. Cách ánh xạ này tương ứng với hàm router trong M2.

Với model dbt, `on_schema_change='append_new_columns'` hỗ trợ thêm cột mới cho bảng đích khi incremental model có cột bổ sung; cấu hình này không thay thế kiểm tra tương thích schema. Điều kiện `where op is not null` loại tombstone trước `row_number()`, để bản ghi không có payload không tham gia chọn phiên bản mới nhất. `row_number()` chia theo `shipment_id`, sắp theo LSN rồi timestamp giảm dần và lấy `rn=1`, giúp chọn một phiên bản mới nhất cho mỗi vận đơn trước merge.

Model tham khảo còn biểu diễn delete bằng `status='DELETED'` và `is_deleted`, trong khi merge sink của core xóa dòng và giữ delete watermark riêng. Vì vậy không coi hai cách thể hiện delete này là cùng một triển khai.

## 4. Quyết định kỹ thuật

Quyết định quan trọng nhất là ghi sink trước rồi mới commit offset, đồng thời dùng merge với LSN guard. Nếu commit trước khi ghi sink và consumer dừng ngay sau đó, dữ liệu chưa ghi có thể bị bỏ qua khi khởi động lại. Ghi sink trước tránh trường hợp đó nhưng cho phép nhận lại thông điệp khi crash, nên sink phải xử lý lặp an toàn.

Việc chỉ commit ở cuối batch giúp mô phỏng rõ tình huống crash của đề. Đánh đổi là batch càng lớn thì càng có nhiều thông điệp có thể bị xử lý lại khi lỗi. Bốn lượt đối chứng dùng dữ liệu đầu vào giống nhau để so sánh tác động của kiểu sink và tác động riêng của replay.

## 5. Khó khăn và cách xử lý

Ban đầu terminal chưa nhận lệnh `python`. Môi trường `.venv` được chuẩn bị và các lệnh sau đó gọi trực tiếp `.venv\Scripts\python.exe`; phiên bản chạy được là Python 3.11.18. Kết quả smoke ban đầu chạy hết nhưng các chỉ số chưa đạt vì code vẫn là placeholder. Điều này giúp phân biệt chương trình chạy không crash với chương trình xử lý đúng yêu cầu.

Trong quá trình kiểm tra bằng công cụ AI, sandbox từng chặn Python với lỗi `uv trampoline failed to spawn Python child process`, `permission denied (os error 5)`. Việc kiểm tra được chạy lại qua cơ chế cấp quyền thực thi của công cụ; không thay engine hoặc test để bỏ qua lỗi môi trường.

Những điểm được xử lý trực tiếp trong code là kiểm tra tombstone trước khi đọc payload, giữ nguyên offset khi crash, dùng append baseline để đo riêng phần replay và kiểm tra khóa default để không từ chối nhầm giá trị 0. Đây là các trường hợp cần phòng ngừa và xác minh qua test, không phải tất cả đều là lỗi đã xảy ra trong lần làm.

## 6. Tự đánh giá và sử dụng AI

Code đã triển khai đủ CP1–CP5. Kết quả core là 10 test đạt; edge cases và FROZEN là 18 test đạt. Khi chạy toàn bộ `lab/tests`, kết quả là 33 test đạt, bao gồm thêm các kiểm tra nội dung gói bài học. Điểm chính thức vẫn do TA đánh giá dựa trên code, bằng chứng và khả năng giải thích, không tự suy ra điểm tối đa từ số test xanh.

ChatGPT/Codex đã hỗ trợ giải thích yêu cầu, trực tiếp chỉnh sửa bảy hàm, chạy lệnh kiểm tra, lưu đầu ra thực tế và soạn báo cáo theo yêu cầu của em. Bài không được trình bày như toàn bộ code và thao tác kiểm thử đều do em tự thực hiện không có hỗ trợ. Em đã cung cấp đầu ra kiểm tra Python, FROZEN và smoke ban đầu trong cuộc trao đổi; các lần kiểm tra hoàn chỉnh tiếp theo được công cụ chạy trong workspace. Không ghi nhận thêm thao tác tự kiểm của em khi chưa có bằng chứng.

Báo cáo này cần được em đọc, kiểm tra và diễn đạt lại từ hiểu biết của mình trước khi nộp, vì quy định của lab yêu cầu học viên tự viết báo cáo và tự giải thích kết quả. Phần Docker/dbt mới dừng ở phân tích cấu hình. Chưa có bằng chứng đã chạy stack production, hoàn thành vấn đáp, push phiên bản cuối hoặc nộp link trên LMS.

## 7. Tài liệu tham khảo

- [README của bài](../../README.md): phạm vi và các lệnh chạy.
- [Student guide](../../docs/student_guide.md): hướng dẫn M1–M5.
- [Checkpoints](../../docs/CHECKPOINTS.md), [rubric](../../docs/RUBRIC.md), [quy định](../../docs/RULES.md), [hướng dẫn nộp](../../docs/SUBMISSION.md).
- [Engine được cấp](../../lab/src/pipeline_engine.py), [autograder](../../lab/tests/autograder/test_lab.py), [edge cases](../../lab/tests/test_edge_cases.py): API và điều kiện kiểm tra.
- [Docker Compose](../../docs/references/docker/docker-compose.yml), [connector](../../docs/references/docker/debezium-postgres-connector.json), [model dbt](../../docs/references/docker/dbt_fct_cod_settlement.sql): phân tích phần S1.
- ChatGPT/Codex: hỗ trợ triển khai, kiểm tra và soạn bản báo cáo; không sử dụng lời giải supporter.
