# Tái tạo hồ sơ

Hồ sơ lấy số liệu từ `docs/evidence/movielens-final-01/`, không lấy số đếm từ plan. Dùng Python riêng để không thay môi trường Hermes hoặc Hadoop; requirements khóa các phiên bản đã dùng. LibreOffice và Poppler phải có trên host.

```bash
python3 -m venv .venv/documents
.venv/documents/bin/python -m pip install -r tools/documents/requirements.txt
.venv/documents/bin/python tools/documents/build_report.py
.venv/documents/bin/python tools/documents/build_slides.py
.venv/documents/bin/python tools/documents/verify_documents.py
.venv/documents/bin/python tools/documents/render_review.py
```

`BaoCao.pdf` được export trực tiếp từ DOCX; slides PDF từ PPTX. Không dựng lại một PDF khác nội dung bằng thư viện PDF. PNG review sinh ở `.superpowers/render/` và không commit; phải nhìn từng trang/slide để phát hiện overflow chứ không chỉ kiểm text. Sau khi sửa placeholder tên/MSSV bằng Office, export PDF lại và kiểm bố cục.

Nguồn văn bản trong `BaoCao.md` được build script tái tạo; để giữ thay đổi khi rebuild, sửa nội dung nguồn ở `build_report.py`. Tương tự, slides/notes ở `build_slides.py`. Sơ đồ PNG dùng chung cho report và slides. References được tạo từ `docs/sources/ledger.json` tại thời điểm biên soạn và lưu `references.txt`; build hồ sơ không cần cài Hermes.

Các số `63/5/4` là kết quả suite sau fix pass của review cuối, không phải hằng số tính bằng library. Nếu code đổi, chạy suite và MovieLens lại rồi cập nhật evidence/report/slides; không chỉ sửa số trình bày. PDF/DOCX/PPTX có placeholder hành chính chủ đích, không tự bịa danh tính.
