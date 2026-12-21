> Review lịch sử của bản trước. Kết luận hiện tại và việc đóng metadata finding: xem `docs/review/audit-v2.md`.

# Review độc lập cuối — phạm vi a80eca4..7f4437b

Reviewer độc lập read-only, model gpt-6.1-sol-900k, không thay checkout/index/HEAD hoặc DB. Reviewer đọc code, spec, evidence, DOCX/PDF/PPTX và contact sheets; chạy unit suite 56 passed ở bản trước sửa. Không phát hiện Critical. Verdict ban đầu: With fixes.

## Important — đã tái hiện và sửa trong một fix pass

1. **Mongo ID thập phân bị cắt trước validation.** Reviewer gọi converter thật JAR 10.7.0 và thấy 10.75→10, 1.5→1. Hai regression cho user_id/movie_id ban đầu DID NOT RAISE. Reader nay giữ biểu diễn ID StringType không mất thông tin và lấy BSON type bằng aggregation `$type`; chỉ chấp nhận int/long nguyên dương trong miền INT rồi mới cast. Converter JAR thật được dùng trong test, không thay converter bằng mock.
2. **Run lỗi còn metrics success.** Fault injection ghi terminal state, ghi metrics sau replace và Spark shutdown đều tái hiện lỗi. Nay shutdown chạy trước terminal publication; metrics là marker được công bố cuối; exception thu hồi metrics và ghi failed. Cleanup không được che lỗi chính. Ba regression ban đầu fail, sau sửa pass.
3. **CSV record toàn trường rỗng bị bỏ qua.** Hai regression cho movies `,` và ratings `,,` ban đầu không bị profile từ chối. Nay `_rows` từ chối record rỗng và được seed dùng chung. Test kiểm lỗi xuất hiện trước mọi kết nối DB. Dòng trắng vật lý do CSV parser bỏ qua khác record có delimiter.

Bảy regression RED→GREEN: 7 failed trước sửa, 7 passed sau sửa. Full suite sau fix: 63 unit + 5 integration + 4 E2E passed, 1 partial-seed opt-in skip. Lần full suite đầu lộ classpath JAR thiếu vì gateway JVM do unit khác khởi tạo trước; conftest đặt classpath trước gateway đầu tiên, không che hoặc skip regression. Số liệu final acceptance sau cùng được ghi ở docs/evidence/fixture/test-summary.json.

## Minor — hoãn, công khai giới hạn

Readiness reader chưa kiểm đầy đủ cardinality đúng một marker/DB, grammar SHA-256 và miền counts tại thời điểm đọc. Seeder hiện tạo đúng cấu trúc; pipeline vẫn so markers và kiểm counts/contract dữ liệu; verifier so source ID với CSV manifest. Nguồn được yêu cầu bất biến và không sửa metadata thủ công. Nếu DB bị sửa ngoài seeder, metadata hỏng cùng kiểu ở cả hai DB có thể qua lớp readiness ban đầu. Không coi lớp này là xác thực chống DB độc hại. Hardening metadata là việc nhỏ được hoãn, không âm thầm tính là đã sửa.

## Các hành vi reviewer đặt ngoài phạm vi — quyết định của người thực thi

- Concurrent writes/transaction xuyên DB/cluster/streaming: giữ ngoài phạm vi vì spec là batch local với nguồn bất biến. Chi phí nếu dùng sai giả định: không đảm bảo snapshot nhất quán khi nguồn ghi đồng thời.
- TLS DB production: không bổ sung cho demo Compose private, không thay đổi HTTPS downloader. Chi phí nếu triển khai ra ngoài host: phải thiết kế TLS/secret manager và threat model riêng.
- Máy thành viên/Windows/macOS/build không cache: không tuyên bố đã kiểm, chỉ clean clone cùng Linux host có cache. Chi phí: nhóm phải kiểm môi trường bàn giao thực tế.
- Tên/MSSV/rubric/mẫu bìa: giữ placeholder rõ ràng, không bịa. Chi phí: nhóm điền và đối chiếu rubric trước nộp.
- Reviewer không chạy integration/E2E gây mutation: người thực thi đã chạy lại toàn suite trong namespace fixture và acceptance tạo namespace mới. Chi phí: không suy rộng test sang nguồn production có ghi đồng thời.

Sau fix không dispatch re-review; gate là regression RED→GREEN, suite xanh, MovieLens rerun và hồ sơ cập nhật. Không merge/push remote.