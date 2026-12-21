# Câu hỏi phản biện và trả lời

1. **Vì sao cần hai DB?** Để minh họa ingestion đa nguồn trong phạm vi học phần. Không nói tách hai DB là tối ưu cho MovieLens production; đây là nguồn mô phỏng được seed từ CSV.
2. **Vì sao Spark khi dữ liệu nhỏ?** Để học DataFrame, hai connector, schema, snapshot và phép nối/nhóm. Python đơn thuần cũng giải được bài nhỏ; không tuyên bố Spark nhanh hơn.
3. **local[2] có phải cluster không?** Không. Đây là hai worker threads trên một máy. Docker containers không tạo bằng chứng scale-out.
4. **Seed khác ingest thế nào?** Seed chuyển CSV vào DB bằng write accounts. Ingest chỉ đọc DB bằng read accounts và không có CSV mount. Verifier riêng có CSV để kiểm toán.
5. **Phim chưa chấm có avg bằng 0 không?** Không. Count bằng 0 nhưng avg NULL. Điểm 0 nằm ngoài thang hợp lệ; thay NULL bằng 0 làm sai ý nghĩa.
6. **Duplicate và orphan xử lý sao?** Từ chối nguồn thay vì tự dedupe/drop. Seed có index và validation; Spark kiểm lại sau đọc, không tin index thay cho kiểm hợp đồng.
7. **Đếm đúng là đủ chưa?** Chưa. Có thể sai title/avg trong khi counts vẫn đúng. Verifier tính bằng Python độc lập, so toàn report và toàn CSV–DB–Parquet; test cố tình sửa nội dung phải bị phát hiện.
8. **Tái lập thế nào?** README init/build/up/download/profile/seed/run/verify/down trên clone sạch, namespace/volumes mới. Đã kiểm cùng host, cache build được dùng lại; chưa kiểm máy nhóm khác.
9. **Seed có atomic giữa hai DB không?** Không có distributed transaction. Mongo có thể để lại prefix/pending; marker không cùng ready bị từ chối. Recovery giữ evidence, dùng namespace mới hoặc xử lý có chủ đích, không auto truncate.
10. **Marker có đảm bảo snapshot tuyệt đối không?** Không. Job so markers trước/sau và yêu cầu nguồn bất biến; không cam kết phát hiện sửa concurrent không đổi marker.
11. **Vì sao Java 17 thay 11?** Java 17 trong runtime đã kiểm connector thật. Nếu rubric yêu cầu 11, phải đổi và test lại; rubric chưa được cung cấp.
12. **Bản latest có thay đổi thì sao?** Manifest ghi ZIP/file SHA-256. Hash khác phải profile và ghi evidence mới, không thay số đo bằng số tham chiếu. Không dùng latest làm benchmark nghiên cứu bất biến.
13. **Mật khẩu được bảo vệ ra sao?** .env 0600 ignored; không publish DB ports; spark-job chỉ có read secrets; lỗi không ghi connector exception có URI/credentials. Đây là biện pháp local demo, không thay TLS/secret manager cho production.
14. **Lỗi thật từng phát hiện?** Quote phim 7789 và trailing whitespace phim 27008 bị Spark CSV writer xử lý khác parser Python. Regression fail trước sửa; đổi quote escaping và tắt trim, rồi MovieLens-05/06 so toàn giá trị đạt.
15. **Quyền dùng dữ liệu?** Ghi nhận GroupLens/Harper–Konstan 2015, giữ điều kiện README cho trích/biến đổi, không hàm ý bảo trợ; thương mại cần xin phép theo README.
16. **Giới hạn verifier?** Nó collect dữ liệu về driver để so toàn bộ bộ nhỏ này; chưa phải verifier scale-out cho hàng tỷ dòng. Kết quả không chứng minh hiệu năng hoặc tính production.
