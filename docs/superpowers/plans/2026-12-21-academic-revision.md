# Academic Revision & Project Re-audit Implementation Plan

**Goal:** Rà lại dự án theo spec/plan gốc, sửa bug có bằng chứng; thay báo cáo thực hành cũ bằng báo cáo học thuật 10 mục đúng yêu cầu mới; chỉ xây slide sau khi báo cáo đã hoàn chỉnh.

**Yêu cầu người dùng:** Nội dung tiếng Việt; 10 chương theo tên đã cung cấp; Related Works có tổng hợp theo chủ đề, không liệt kê công nghệ; dữ liệu/thiết kế/phương pháp/thực nghiệm/kết quả/thảo luận tách bạch; tài liệu tham khảo thực sự được đọc và dùng. Slide Material Design, light theme, có bảng/biểu đồ trực quan từ báo cáo.

**Lựa chọn triển khai:** Giữ DOCX/PDF/PPTX và bộ evidence hiện có, không đổi dataset hoặc scope. Code audit độc lập read-only đối chiếu plan; người thực thi xác minh và sửa bằng regression nếu phát hiện. Báo cáo có bìa nhóm, tóm tắt, mục lục, danh mục hình/bảng, caption/nguồn, tài liệu tham khảo đánh số nhất quán. A4, serif 13pt, giãn dòng 1.5, lề trái 3cm/còn lại 2–2.5cm là lựa chọn dàn trang của người biên soạn, không tuyên bố mẫu chính thức của trường. Không dùng số trang mục tiêu để độn nội dung.

**Thông tin nhóm được đọc từ ảnh:** Ngô Anh Đức—25MS13292; Đỗ Quang Hiệp—25MS13293; Trần Quang Tùng—25MS13295; Hoàng Quốc Anh—25MS13296. Không đưa ngày sinh/email vào hồ sơ. Giảng viên chưa biết thì để trống rõ ràng, không bịa.

## 1. Audit và dữ liệu nguồn
- [x] Đối chiếu 12 tasks và spec với code/tests/evidence; không tin checkbox cũ.
- [x] Chạy tests/probes và ghi finding file:line/mức độ/kết quả; lỗi mới phải RED→GREEN.
- [x] Phân tích CSV thực, run metadata và môi trường host; lưu dữ liệu biểu đồ và các mẫu đo. Không gọi hai run nhỏ là benchmark so sánh framework.
- [x] Nếu code runtime đổi, chạy lại pipeline/verifier và cập nhật provenance trước khi chốt hồ sơ.

## 2. Báo cáo
- [x] Đọc và lập ledger cho bài báo MovieLens, Spark SQL và tài liệu primary liên quan; cite trong nội dung và bibliography thực.
- [x] Viết 10 mục theo yêu cầu, tập trung nguyên lý, lập luận, giả định, kết quả phân tích và trade-offs; không chỉ đổi tên tiêu đề hoặc nhồi code.
- [x] Bổ sung ít nhất các bảng schema/yêu cầu/test/result và hình kiến trúc, lifecycle, phân bố rating, mức độ phủ rating theo phim. Tính thống kê từ dữ liệu thật.
- [x] Tạo DOCX với tên/MSSV nhóm, mục lục và danh mục hình/bảng cập nhật được; xuất PDF từ chính DOCX.
- [x] Kiểm source/citation, headings, bảng/hình, số liệu, tên nhóm và đọc/nhìn mọi trang sau render.

## 3. Slide sau báo cáo
- [x] Tạo outline truy về các chương của báo cáo đã kiểm; không giữ hạn chế 10 slide cũ nếu nội dung cần thêm.
- [x] Material light: nền surface sáng, primary/container rõ vai trò, Roboto, phân cấp display/headline/body, bố cục ít chữ; bảng/biểu đồ có đơn vị/nguồn, không dùng KPI cards thay toàn bộ hình minh họa.
- [x] Dùng chung dữ liệu biểu đồ và kết quả với report, có notes và trích nguồn; export/đọc lại/nhìn từng slide.

## 4. Handoff
- [x] Cập nhật validators không hardcode 7 chương/9 trang/10 slide cũ; kiểm yêu cầu cấu trúc và tính nhất quán.
- [x] Lập audit report và requirement traceability; ghi rõ cái đã kiểm và giới hạn chưa kiểm.
- [x] Commit local, giữ branch; không push/merge hoặc can thiệp Hadoop/DB ngoài namespace dự án.
Verification evidence: docs/review/audit-v2.md; docs/evidence/academic-revision/documents.json, review-resolution.json, visual-review.json; docs/evidence/release-summary.json. Runtime logic efd97d4; final acceptance academic-03/04. Mọi giới hạn host/rubric/giảng viên giữ công khai.
