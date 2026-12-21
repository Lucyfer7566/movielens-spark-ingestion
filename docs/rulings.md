# Quyết định đã thực hiện và chi phí nếu giả định sai

1. **JDK 17 thay đề xuất 11:** hai connector đã chạy thật trên runtime này. Nếu rubric bắt buộc 11, cần đổi image và chạy lại smoke/suite/MovieLens.
2. **Thêm CLI download/profile/test sớm tại Task 3:** cần để thực hiện acceptance của task. Chi phí là mở rộng CLI sớm hơn kế hoạch, không thay phạm vi nghiệp vụ.
3. **Entry point khởi tạo UID/GID rồi hạ quyền:** Spark/Hadoop UGI cần tên người dùng có thật; số UID trần từng gây lỗi. Chi phí: cần bảo trì ánh xạ account và kiểm trên host khác.
4. **Tách seed-job và spark-job:** job production không nhận write credentials. Chi phí: giữ cấu hình shared image/runtime hai services đồng bộ.
5. **Đối chiếu toàn bộ trên driver cho bộ nhỏ:** bằng chứng mạnh hơn mẫu tối thiểu, đơn giản. Chi phí: không phù hợp dữ liệu rất lớn, phải thiết kế verifier scale-out nếu mở rộng.
6. **run dùng --no-deps, up riêng:** outage phải thực sự làm run lỗi, không để Compose lặng lẽ bật DB. Chi phí: người dùng phải up trước run.
7. **Live source manifest ignored, provenance giữ trong evidence:** clone sạch tải lại mà không làm yếu overwrite refusal. Chi phí: clone chưa có live manifest cho tới khi download.
8. **BSON int/long cho Mongo IDs:** không chấp nhận double/string IDs để tránh mất thông tin khi converter cast. Chi phí: nguồn khác dùng whole-valued doubles phải định nghĩa migration/normalization rõ ràng.
9. **Giữ concurrency/transaction xuyên DB/cluster/streaming ngoài phạm vi:** đúng spec batch local, nguồn bất biến. Chi phí nếu dùng sai giả định: không đảm bảo snapshot nguồn có ghi đồng thời.
10. **Không thêm TLS DB production cho mạng Compose local:** HTTPS downloader vẫn xác minh TLS. Chi phí triển khai ngoài host: cần TLS/secret manager/threat model khác.
11. **Chỉ công nhận clean clone cùng Linux host, có cache:** không nhận đã kiểm máy thành viên/Windows/macOS/no-cache. Chi phí: nhóm cần thử máy bàn giao.
12. **Giữ placeholder tên/MSSV/rubric:** không bịa đầu vào. Chi phí: nhóm điền và đối chiếu trước nộp.
13. **Reviewer không chạy tests gây DB mutation; người thực thi chạy lại:** final fresh acceptance và full suite có artifact riêng. Chi phí: không suy rộng pass thành bảo đảm với nguồn ghi đồng thời.
14. **Giữ branch local, không tự merge/push:** spec yêu cầu duyệt remote riêng. Chi phí: người dùng quyết định bước tích hợp và tên/visibility repo.

## Quyết định cũ về metadata — đã được thay thế trong audit-v2

Readiness reader chưa harden hoàn toàn cardinality đúng một marker, grammar SHA-256 và miền counts trước khi đọc dữ liệu. Seeder tạo cấu trúc đúng; pipeline kiểm contract/counts và verifier kiểm source manifest. Manual matching corruption cả hai marker có thể qua lớp readiness ban đầu. Đây là một hardening nhỏ được hoãn có công khai, không phải cam kết chống DB độc hại. Xem docs/review/final-review.md.
**Cập nhật audit-v2:** cardinality, SHA grammar, dataset allowlist và count types đã được harden và kiểm regression tại revision `c720799`; đoạn trên là lịch sử quyết định, không còn là finding được hoãn ở bản hiện tại. Marker vẫn không phải chữ ký xác thực nguồn hoặc snapshot xuyên DB.
