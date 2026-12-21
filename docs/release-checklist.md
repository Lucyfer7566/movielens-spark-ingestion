# Release checklist — hoàn tất phạm vi kỹ thuật

Run chuẩn: `movielens-final-01`; run lặp: `movielens-final-02`. Dữ liệu chỉ được công nhận thành công khi có metrics success và verifier passed.

| Gate | Trạng thái / bằng chứng |
|---|---|
| Hai connector đọc DB thật | PASS — smoke thực và hai MovieLens runs |
| Seed an toàn / partial failure | PASS — Task 4, test opt-in namespace riêng |
| Unit / integration / E2E | PASS — 63 / 5 / 4; 1 opt-in skip được ghi riêng |
| Từng DB ngừng / credential / pending / trùng ID | PASS — fixture acceptance log và E2E |
| CSV–DB–Parquet–report values | PASS — toàn bộ dữ liệu run chuẩn |
| MovieLens chạy lặp | PASS — 9.742 rows; counts/title exact, avg 1e-9 |
| Clone sạch cùng host | PASS — bda501-repro-final, cache được ghi rõ |
| Word/PDF | PASS — 9 trang, export cùng nội dung, readback và nhìn toàn bộ trang |
| PPTX/PDF/notes | PASS — 10 slides, notes đầy đủ, nhìn toàn bộ slides |
| Demo namespace riêng | PASS — demo-final-01; read nguồn thật → run → verify, đã dừng containers |
| Reviewer độc lập | PASS — review độc lập; 3 Important sửa RED→GREEN, suite xanh, rerun MovieLens; 1 Minor công khai hoãn |
| Git hygiene / local commit cuối | PASS — quét tracked paths và .env secrets, kể cả Office ZIP; local commits, không remote |
| Remote / merge | KHÔNG THỰC HIỆN — chờ người dùng duyệt riêng |

## Việc hành chính và giới hạn không được giả báo PASS

- Chưa có 4 tên/MSSV, giảng viên, lớp/học kỳ: giữ `[CẦN ĐIỀN]` trên bìa và slides.
- Chưa có rubric/mẫu bìa: nhóm phải đối chiếu trước nộp; Java 17 đã kiểm thực tế nhưng chưa biết có yêu cầu riêng Java 11 không.
- Chưa kiểm trên máy thành viên khác/Windows/macOS, không gọi clone cùng host là kiểm đa nền tảng.
- Không benchmark, không cluster, không transaction xuyên DB, nguồn phải bất biến; verifier collect về driver dành cho tập nhỏ.
- Giữ nhánh local `feat/movielens-ingestion`; không tự merge/push. Trước khi tạo remote cần người dùng chọn tên repo và private/public. Sau khi được duyệt mới cấu hình origin và push nhánh; không tự tạo repo public.

## Lệnh bàn giao

Xem README để chạy lại. Máy hiện tại đã seed MovieLens: dùng `./project.sh up`, `run --dataset movielens --run-id ID_MOI`, `verify --run-id ID_MOI`, `down`; không seed lại. `docs/demo/demo.md` có lệnh đọc hai DB bằng read accounts và hướng xử lý khi live lỗi.
## Review và quyết định

Xem `docs/review/final-review.md` cho findings/fix/tests và `docs/rulings.md` cho toàn bộ quyết định cùng chi phí nếu giả định sai. Minor hoãn: readiness metadata cardinality/grammar hardening; không nhận marker là chữ ký nguồn, không hỗ trợ DB bị sửa thủ công đồng thời. Gate hoàn thành kỹ thuật không thay việc nhóm điền thông tin hành chính và đối chiếu rubric.
