# Thiết kế slide dựa trên báo cáo học thuật

- Nguồn nội dung bắt buộc: BaoCao.md đã có đủ 10 chương và đã qua readback DOCX–PDF. Số liệu dùng cùng accepted-run/test summary/analysis như report.
- 20 slide dự kiến, không giữ giới hạn 10 slide cũ. Phần References có 2 slide để không thu chữ quá nhỏ. Mỗi slide nối rõ với chương/mục trong report; notes lấy từ đúng đoạn nội dung liên quan.
- Material-inspired light: surface F8FAFF, card FFFFFF, primary 0B57D0, primary-container E8F0FE, on-surface 202124, secondary 00796B; Roboto, phân cấp headline 30/body 22–25/label10–14. Không gọi PPTX tĩnh là triển khai đầy đủ Material Components tương tác.
- Native PowerPoint charts: phân bố mức điểm, mức phủ rating theo phim, kết quả test theo lớp, hai khoảng thời gian quan sát. Dữ liệu chỉnh sửa được, đọc lại từ workbook của chart để so với source. Không vẽ biểu đồ so hiệu năng framework khi chưa đo.
- Native tables: nhóm, related works, schema, modules, fixture, environment, source/output counts, audit gates và trade-offs. Không thay mọi phân tích bằng các KPI card.
- Biểu đồ bắt đầu trục số lượng từ 0; nhãn có đơn vị. Coverage chart giữ nhóm 0; timing chart nói rõ không phải benchmark, không ước lượng confidence từ hai run.
- Tài liệu tham khảo thiết kế: Material Design 3, Color roles (https://m3.material.io/styles/color/roles); Applying type (https://m3.material.io/styles/typography/applying-type); Fonts (https://m3.material.io/styles/typography/fonts), truy cập 21/12/2026. Các nguồn này chỉ hướng dẫn hình thức; không phải bằng chứng dữ liệu hoặc kết quả hệ thống.
- Visual gate là quan sát ảnh export từng slide; script kiểm tọa độ/notes không được tự ghi đã kiểm text overflow.
