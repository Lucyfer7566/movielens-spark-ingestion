# 1. Hai nguồn, một báo cáo kiểm chứng được
- BDA501 · MySQL & MongoDB → Spark
- MovieLens ml-latest-small · full batch · local[2]
- Nhóm 4 người: họ tên/MSSV [CẦN ĐIỀN]
- Run chuẩn movielens-final-01 · 21/12/2026

Ghi chú: Mở đầu bằng mục tiêu ingestion đa nguồn, không phải hệ gợi ý phim. Nhóm điền tên/MSSV trước khi nộp. Dữ liệu được seed vào hai DB để mô phỏng hai hệ nguồn; không nói đây là kiến trúc thật của MovieLens. Kết quả hôm nay được truy về run movielens-final-01 và bộ evidence đã lưu.

# 2. Vì sao chọn MovieLens?
- movies và ratings có khóa chung movieId
- Câu hỏi hẹp: số lượt, điểm trung bình, phim chưa chấm
- Quote / Unicode / whitespace là case dữ liệu thật
- Bản latest có thể đổi → ghi checksum, không chỉ ghi URL [1]

Ghi chú: MovieLens đơn giản hóa phần nghiệp vụ để tập trung vào connector và chất lượng dữ liệu. Không diễn giải rating là thước đo chất lượng khách quan hoặc làm bảng xếp hạng phim. Trang GroupLens cảnh báo latest thay đổi; source ID trong manifest là checksum ZIP đã dùng. Đây là demo học phần, không phải benchmark nghiên cứu trên một tập latest không xác định.

# 3. Phạm vi được giữ nhỏ và rõ
- Đọc trực tiếp MySQL bằng JDBC, Mongo bằng connector
- Parquet snapshot → group ratings → LEFT JOIN movies
- Không Kafka / streaming / HDFS / ML / dashboard
- Docker Compose đóng gói runtime, không biến local thành cluster

Ghi chú: Spark chạy local[2], tức hai worker threads trên cùng máy chứ không phải hai node. Docker giúp nhóm dùng cùng Java/Spark/connector nhưng không chứng minh khả năng scale-out. Gói apt/build tooling chưa snapshot nên cũng không hứa mọi lần build tương lai giống từng byte. Mỗi điểm ngoài phạm vi chỉ là hướng phát triển, không nhận là đã làm.

# 4. Schema và toàn vẹn dữ liệu
- MySQL: movie_id INT PK · title VARCHAR(512)
- Mongo: user_id / movie_id · rating double
- ID nguyên dương · rating 0.5–5.0 theo bước 0.5
- Không duplicate / orphan / cast mất dữ liệu

Ghi chú: Không dùng Mongo _id để nối. Khóa cặp user_id/movie_id được kiểm cả ở nguồn và DataFrame, không tin index thay cho validation. Danh mục rỗng bị từ chối; ratings có thể rỗng nếu metadata đúng. Khi ratings rỗng, mọi phim vẫn phải có count 0 và avg NULL. Title giữ nguyên cả khoảng trắng, không chuẩn hóa âm thầm.

# 5. Luồng ingestion và ranh giới quyền


Ghi chú: CSV chỉ được mount cho seed/profile/verifier, không mount vào spark-job ingest. Seed-job có tài khoản ghi riêng; Spark chỉ có read credentials. Hai marker ready phải cùng dataset/source ID/counts. Parquet được đọc lại rồi mới transform. Mạng Compose không publish cổng DB. Không có transaction xuyên hai DB: nguồn phải bất biến trong phép demo/đối chiếu.

# 6. Hai connector, một hợp đồng đầu ra
- JDBC: driver class + URL + read account [2]
- MongoDB: format mongodb + explicit schema [3]
- JAR nằm sẵn trong image; không tải lúc ingest
- Group trước LEFT JOIN; count=0 nhưng avg giữ NULL

Ghi chú: Connector/J và Mongo Spark Connector được pin đúng artifact Scala 2.12 và smoke-test thật. Java 17 được dùng vì runtime này đã đọc thành công cả hai DB; nếu rubric yêu cầu Java 11 cần kiểm lại. Trước khi success, job đọc CSV report lại và tính expected độc lập bằng Python từ snapshot. Đọc CSV ở verifier là đối chiếu, không phải lén dùng CSV làm nguồn Spark.

# 7. Kiểm số lượng và cả nội dung
- 63 unit + 5 integration + 4 E2E passed
- 1 test opt-in skipped; partial-seed đã chạy riêng và pass
- Dừng từng DB / sai credential / pending / trùng run ID
- Verifier phát hiện title/avg sai dù counts không đổi

Ghi chú: Nêu rõ skip không phải pass. Acceptance dùng namespace mới và kiểm DB ngừng thật, không tự khởi động phụ thuộc. Partial seed có prefix Mongo và marker pending, MySQL rollback; ingest từ chối. Đã phát hiện lỗi quote của phim 7789 và whitespace phim 27008 khi chạy MovieLens; regression từng lỗi được quan sát fail rồi pass. Evidence ghi test và quét secret, không chứa mật khẩu.

# 8. Kết quả run thật: movielens-final-01
- 9,742 phim · 100,836 ratings
- 610 users · 18 phim chưa chấm
- Toàn CSV–DB–Parquet–report đã đối chiếu
- Run movielens-final-02 giống theo giá trị; avg abs_tol=1e-9

Ghi chú: Nguồn bảng số liệu là docs/evidence/movielens-final-01/metrics.json và verification.json. Toy Story id 1 có 215 ratings, avg khoảng 3.92093; phim id 1076 chưa chấm có count 0/avg NULL. Không gọi avg NULL là điểm 0. Không so bytes file vì Spark có partition/metadata khác nhau; so khóa/title/count exact và avg tolerance. Đây không phải benchmark hiệu năng.

# 9. Demo và tái lập
- ./project.sh up → run --dataset movielens --run-id ID_MOI
- ./project.sh verify --run-id ID_MOI
- Mở report / metrics / phim 1076 chưa chấm
- Clone sạch cùng host đạt; không dùng lại volumes/output

Ghi chú: Trước buổi trình bày kiểm Docker, DB healthy, metadata đúng và ID chưa tồn tại. Namespace demo riêng đã chạy seed→run→verify. Nếu live lỗi, nói rõ lỗi và mở bộ evidence của movielens-final-01, không giả rằng evidence cũ là kết quả mới. Repro ở bda501-repro-final dùng secrets/dataset/volumes/output mới; Docker cache được dùng lại. Chưa kiểm máy thành viên khác hoặc Windows/macOS.

# 10. Kết luận và giới hạn
- Đã chứng minh đường dữ liệu và khả năng kiểm toán
- Không transaction xuyên DB; giữ nguồn bất biến
- local[2] + driver-side verifier chỉ dành cho bộ nhỏ
- Tiếp theo: thử máy nhóm khác, kiểm rubric và điền thông tin

Ghi chú: Kết luận vừa đủ evidence: hai connector thật hoạt động, phim chưa chấm không bị mất, errors không bị báo success, clone sạch cùng host tái lập. Không hứa production hoặc tốc độ vượt trội. Nhóm điền bốn tên/MSSV, giảng viên/lớp và rà rubric. Remote chưa push vì cần người dùng duyệt. Nguồn chính thức và điều kiện dữ liệu dưới đây.

Sources:
[1] https://grouplens.org/datasets/movielens/latest
[2] https://spark.apache.org/docs/3.5.10/sql-data-sources-jdbc.html
[3] https://www.mongodb.com/docs/spark-connector/v10.x/batch-mode/batch-read
Dữ liệu: Harper–Konstan 2015, DOI 10.1145/2827872. Trích dữ liệu chịu điều kiện GroupLens; không hàm ý bảo trợ. Evidence nội bộ: docs/evidence/movielens-final-01/ và accepted-run.json.