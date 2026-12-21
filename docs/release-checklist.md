# Release checklist — bản sửa học thuật / audit-v2

Runtime logic: `efd97d457be0170fa47354006cc9d921cdb40d93`. Run chuẩn `academic-03`, lặp `academic-04`. Các `movielens-final-*` là evidence lịch sử bị thay thế sau khi phát hiện provenance mâu thuẫn; không sửa hash cũ để hợp thức hóa.

| Gate | Kết quả / bằng chứng hiện tại |
|---|---|
| Hai connector đọc DB thật | PASS — accepted/repeat, CSV–DB–Parquet đầy đủ giá trị |
| Seed an toàn / partial failure | PASS — regression/integration và opt-in riêng `bda501-partial-academic-v2`, 1 passed |
| Unit / integration / E2E | PASS — 117 / 5 / 4; 1 opt-in skip riêng trong suite |
| Từng DB ngừng / lỗi / credentials | PASS — DB bị dừng thực, CLI exit2, secret scan; fixture/acceptance.log |
| Repeat report | PASS — 9.742 rows, title/count exact, avg abs_tol1e-9 |
| Runtime provenance | PASS — image content ID pin trước run; revision/fingerprint ghi lúc build và so package bytes thực |
| Clone sạch cùng host | PASS — `bda501-repro-academic-v2`, secrets/download/volumes/output mới, cache Docker được công khai |
| Demo | PASS — `demo-academic-02`, đã run và verify, containers dừng, volumes giữ |
| DOCX/PDF học thuật | PASS programmatic — 10 chương, 32 trang, 6 hình, 13 bảng, 12 references; mọi cell DOCX/PDF so matrix |
| PPTX/PDF | PASS programmatic — 20 slide light Material-inspired, 9 bảng, 4 charts editable, notes truy report |
| Visual toàn bộ artifacts | PASS — parent đã xem toàn bộ bản cuối, sửa slide10 và paragraph tail; gate `academic-revision/visual-review.json` gắn SHA PDF |
| Release/hygiene | Chỉ PASS sau `check_hygiene.py` và `verify_release.py`; xem JSON, không dựa bảng này |
| Remote / merge | Người dùng đã duyệt tạo repo public và push; xác nhận remote ghi riêng tại `docs/publication.md` |

Tên/MSSV 4 thành viên đã điền theo ảnh trong `docs/team.json`, không đưa email/ngày sinh hoặc tự bịa phân công. Giảng viên: **PGS.TS. Phan Duy Hùng**. Rubric/mẫu bìa chưa được cung cấp; không giả báo đã đáp ứng mẫu trường.

Giới hạn: chỉ một Linux host, nguồn bất biến; không transaction/snapshot xuyên DB, benchmark so framework, streaming hoặc cluster. Verifier collect dùng cho dữ liệu nhỏ; chưa kiểm PowerPoint native trên máy thành viên khác. Pyright ngoài document venv có thể báo missing imports; imports document packages trong venv đã được thực thi thành công, không cài thêm vào Python Hermes/Hadoop để che cảnh báo.

Hướng dẫn: README, `tools/documents/README.md`, `docs/demo/demo.md`, `docs/demo/qa.md`. Nguồn MovieLens hiện đã seed: `up` → `run --dataset movielens --run-id ID_MOI` → `verify --run-id ID_MOI` → `down`, không seed lại. Bằng chứng hiện tại và RED→GREEN nằm trong `docs/review/audit-v2.md`; review cũ được giữ đúng tính chất lịch sử.
