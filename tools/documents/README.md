# Tái tạo hồ sơ học thuật

Nguồn số liệu duy nhất được chọn bởi `docs/evidence/accepted-run.json` (hiện tại `hdfs-accept-20261222-b` / `hdfs-accept-20261222-c`). Không lấy số liệu từ checkbox của plan hoặc mutable Docker image tag. Runtime revision, image content ID, HDFS URI và server/client version đều phải lấy từ evidence của chính run đó.

## Môi trường

Dùng Python/venv riêng, không thay Python Hermes/Hadoop. Cần LibreOffice, Poppler (`pdftoppm`, `pdftotext`), font Tinos và Roboto. `export_office.py` dùng Python hệ thống có LibreOffice UNO (`python3-uno` trên Ubuntu/Zorin), còn builders/validators dùng venv với requirements đã khóa.

```bash
python3 -m venv .venv/documents
.venv/documents/bin/python -m pip install -r tools/documents/requirements.txt
.venv/documents/bin/python tools/documents/collect_host.py
.venv/documents/bin/python tools/documents/analyze_data.py
.venv/documents/bin/python tools/documents/build_report.py
.venv/documents/bin/python tools/documents/verify_academic_documents.py --report-only
# Chỉ build slide sau khi report đã qua gate và đã rà nội dung:
.venv/documents/bin/python tools/documents/build_slides.py
.venv/documents/bin/python tools/documents/verify_documents.py
.venv/documents/bin/python tools/documents/render_review.py
.venv/documents/bin/python -m unittest discover -s tools/documents -p test_document_gates.py -v
```

`build_report.py` / `build_slides.py` là entrypoint tương thích, gọi academic builder rồi export PDF. Báo cáo A4 10 chương có TOC/danh mục hình/danh mục bảng được LibreOffice cập nhật; không cố định số trang. Slide Material-inspired light dùng Roboto, bảng và 4 native charts chỉnh sửa được. PDF được xuất từ chính DOCX/PPTX, không tái tạo nội dung bằng thư viện PDF khác.

## Nguồn biên soạn

- Nội dung report: `docs/report/report-template.md`; metadata nhóm: `docs/team.json`; references: `docs/sources/academic-references.json`, việc đọc nguồn: `academic-ledger.json` và `research-notes.md`.
- `BaoCao.md` là output, không sửa trực tiếp nếu muốn giữ thay đổi sau rebuild. Builder lấy HDFS URI, server image pin, server version và Hadoop client version từ metrics/provenance của accepted run; không hardcode provenance vào report.
- Slide: `build_academic_slides.py`, outline/metadata dưới `docs/slides/`. Notes trích nội dung từ đúng section của report; không đưa ngày sinh/email vào hồ sơ.
- CSV phân tích thật và run intervals: `analyze_data.py` → `docs/evidence/academic-revision/analysis.json`, figures dưới `docs/assets/academic/`. Bắt buộc có CSV live cùng manifest để tính lại; CSV/ZIP/large output không commit.
- Unit/integration/E2E totals được đọc từ fixture summary, không hardcode. Nếu runtime thay đổi phải chạy suite + accepted/repeat + verifier trước khi rebuild.

## Gate và giới hạn

`verify_academic_documents.py` kiểm đủ 10 chương, thành viên, run identity, citation/reference consistency; so mọi bảng DOCX–PDF theo matrix và PPTX–PDF theo cell crop đúng tọa độ; so native chart values và notes. Artifact hashes ràng buộc readback với file đã kiểm.

Ảnh review ở `.superpowers/render/` được Git ignore. Phải xem mọi trang/slide, mở full-size nơi contact sheet không đủ rõ. Shape bounds/export/text readback không chứng minh không overflow. `visual-review.json` là gate riêng, ghi phạm vi và SHA PDF sau kiểm thực; rebuild bất kỳ PDF làm gate cũ không còn hợp lệ. `scripts/verify_release.py` từ chối gate stale. Các giới hạn chưa kiểm PowerPoint native, host khác và rubric phải nêu rõ thay vì tự báo PASS.
