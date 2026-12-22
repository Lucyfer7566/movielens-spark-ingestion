# Đặc tả đồ án BDA501 — MovieLens Spark Ingestion

**Trạng thái:** Đặc tả gốc được cập nhật bởi amendment HDFS ngày 2026-12-21 ở cuối tài liệu. Acceptance/evidence cũ chỉ áp dụng cho kiến trúc trước amendment, không chứng minh yêu cầu HDFS mới.

## 1. Quyết định và mục tiêu

Thực hiện đề tài «Ingest data from MySQL, MongoDB to Spark» bằng MovieLens `ml-latest-small`: danh mục phim trong MySQL, lượt chấm trong MongoDB. Spark đọc trực tiếp hai nguồn, lưu snapshot và tạo một dòng tổng hợp cho mỗi phim. Mục tiêu học tập là ingestion đa nguồn, schema, kiểm tra toàn vẹn, phép nhóm/nối và tái lập; không chứng minh hệ thống phân tán hay hiệu năng vượt trội.

MovieLens được chọn vì hai CSV có khóa chung và câu hỏi nghiệp vụ hẹp. Không chọn bài toán giao hàng/bán hàng vì phát sinh quy tắc không cần thiết cho mục tiêu. Dữ liệu tự tạo chỉ dùng làm fixture. Hai DB là hệ nguồn mô phỏng do dự án tạo, không phải kiến trúc thật của MovieLens.

## 2. Phạm vi

- Batch toàn phần, Spark `local[2]`, một bảng `bda501.movies`, một collection `bda501.ratings`.
- Dùng Docker Compose cho hai DB, HDFS single-node cô lập, seed/test/job; dữ liệu nguồn và convenience export trên host. Không cần giải thích Docker nhập môn trong tài liệu.
- Bắt buộc dùng Hadoop HDFS thật: Spark ghi snapshots Parquet lên HDFS, đọc lại snapshots từ HDFS làm đầu vào transform, ghi report canonical lên HDFS và verifier đọc/kiểm report từ HDFS. HDFS Compose không phải cụm Hadoop host.
- Không Kafka/CDC, YARN, ML, recommendation, dashboard, cloud hoặc xếp hạng phim.
- Người thực hiện là assistant; nhóm có bốn thành viên là đối tượng sử dụng hồ sơ. Không bịa tên, MSSV, tên giảng viên hoặc xác nhận đã chạy trên máy thành viên.
- Không can thiệp Hadoop hiện có, không public DB, không xóa dữ liệu ngoài namespace project, không push remote khi chưa được duyệt.

## 3. Hợp đồng dữ liệu

Nguồn: https://grouplens.org/datasets/movielens/latest/ ; đọc điều kiện trong README của ZIP. Chỉ dùng `movies.csv` (`movieId`, `title`) và `ratings.csv` (`userId`, `movieId`, `rating`). Ghi nguồn, thời điểm tải, SHA-256 và profile vào manifest. Không bỏ xác minh TLS; khi tải lỗi thì sửa trust store hoặc dùng bản sao có nguồn gốc/hash đối chiếu được, không âm thầm đổi dữ liệu.

- MySQL: `movie_id INT PRIMARY KEY`, `title VARCHAR(512) NOT NULL`, UTF-8/utf8mb4.
- Mongo: `user_id`, `movie_id` số nguyên, `rating` số thực; unique index `(user_id,movie_id)`; `_id` không phải khóa nối.
- ID nguyên dương; title không rỗng; rating hữu hạn và thuộc 0.5…5.0 theo bước 0.5. Không trùng khóa danh mục/cặp người–phim, không rating mồ côi.
- Không cast làm mất phần thập phân hoặc tự bỏ dòng sai. CSV có quote, dấu phẩy, Unicode phải đọc đúng. Dataset hai file rỗng bị từ chối; danh mục có phim nhưng không có rating được chấp nhận.
- Seed chỉ vào nguồn trống, kiểm tra cả hai file trước khi ghi. Không hỗ trợ cập nhật đồng thời hoặc seed giao dịch nguyên tử xuyên hai DB. Nếu seed lỗi giữa chừng, không đánh dấu ready; phục hồi trong môi trường dự án riêng.

## 4. Output và kiểm chứng

Canonical run path trên HDFS: `/bda501/<dataset>/runs/<run-id>/`. `raw/movies/` và `raw/ratings/` là snapshots Parquet đọc từ DB; transform chỉ nhận snapshots đã đọc lại từ HDFS. `report/movies/` là CSV canonical bốn cột `movie_id,title,rating_count,avg_rating`, có header; avg trống là NULL, không phải 0. Group ratings trước, LEFT JOIN danh mục sau, số lượt thiếu = 0; avg giữ NULL. Kiểm toán dùng giá trị đầy đủ; định dạng báo cáo chỉ làm tròn khi hiển thị.

`outputs/<run-id>/` trên host giữ lifecycle/evidence (`state.json`, `failure.json`, `metrics.json`, `audit.json`, `schema.json`, `verification.json`) và bản export tiện dụng `report/movies/` được copy từ report HDFS sau khi canonical HDFS đã đọc lại. Không lưu bản local snapshots như dữ liệu chuẩn. Verifier phải kiểm canonical HDFS và xác nhận bản export host nhất quán; local output không thay thế bằng chứng HDFS.

`metrics.json` trạng thái success chỉ xuất hiện sau khi kiểm tra xong. Chứa run/dataset/source-manifest ID, thời điểm bắt đầu/kết thúc, runtime version, các số đếm, trạng thái kiểm tra. Run ID hợp lệ `[A-Za-z0-9][A-Za-z0-9_-]{0,63}`, từ chối thư mục đã có. Run lỗi thoát khác 0, có log đã che secrets, output dở dang không được công nhận thành công.

Kiểm ba bất biến: số report = số phim; movie_id report duy nhất; tổng lượt report = số rating. Thêm kiểm schema, so toàn bộ fixture, các bản ghi mẫu CSV–DB–Parquet và tính avg độc lập bằng Python cho mẫu cố định. So avg với sai số tuyệt đối `1e-9`; không so byte file hoặc thời gian/metadata giữa hai run. Giữ DB bất biến trong mỗi phép đối chiếu; không hứa snapshot giao dịch xuyên nguồn.

Fixture: phim 1,2,3; rating `(10,1,4.0),(11,1,5.0),(10,2,2.5)` → `(movie_id,count,avg)` = `(1,2,4.5),(2,1,2.5),(3,0,NULL)`.

Bản ZIP đã khảo sát có hash `696d65a3dfceac7c45750ad32df2c259311949efec81f0f144fdfb91ebc9e436`, 9.742 phim, 100.836 ratings, 18 phim chưa chấm. Đây chỉ là tham chiếu CSV; thay đổi hash phải được profile lại, không coi là run Spark đã đạt.

## 5. Sản phẩm và ranh giới hoàn thành

- Code + Compose/Dockerfile + tests + fixture + README tiếng Việt + cấu hình mẫu không có secrets.
- `docs/report/BaoCao.docx` và PDF; `docs/slides/ThuyetTrinh.pptx` có speaker notes; kịch bản demo và Q&A.
- Bộ evidence tinh gọn theo run: source profile, software versions, test result, metrics, đối chiếu và sơ đồ. Không commit dữ liệu gốc, output hàng loạt, cache/volume/credential; trích dữ liệu nếu cần phải kèm điều kiện nguồn.
- Chạy lại từ clone sạch trên cùng host bằng namespace/volume khác. Kiểm tra máy thành viên khác ghi là bước bàn giao thủ công chưa kiểm chứng, không giả báo thành công.
- Đủ: hai connector thật đạt, fixture/negative/E2E đạt, MovieLens được đối chiếu, fresh-clone đạt, Word/PDF/PPTX render/đọc lại được và cùng tham chiếu một run. Remote GitHub do người dùng duyệt riêng.

## Amendment ngày 2026-12-21 — HDFS là bắt buộc

Người dùng chốt phương án B: HDFS làm lớp trung gian cho Spark. Amendment này thay thế mọi câu trong bản đặc tả gốc, README, báo cáo, slide và plan cũ nói HDFS/YARN ngoài phạm vi; không thay các ràng buộc khác về batch, dữ liệu MovieLens, schema, seed, kiểm chứng độc lập, bảo mật và không tuyên bố performance/cluster. Xem thiết kế được duyệt tại `docs/superpowers/specs/2026-12-21-hdfs-intermediate-design.md` và plan thực thi tại `docs/superpowers/plans/2026-12-21-hdfs-intermediate-plan.md`.

HDFS được chạy trong Compose cùng mạng với Spark, với NameNode/DataNode và volume riêng theo project; không sử dụng hoặc chỉnh sửa `/home/hdoop` hay HDFS host. Image đã chọn/pull trên linux/amd64: `ghcr.io/apache/hadoop:3.4.3@sha256:2913159244f766a2e4acf370c3cef7a5c0292989b0085e66bc870ba27d576b57`; Hadoop 3.4.3/Java 11 đã được xác nhận trong image, Spark-client compatibility chờ smoke test Task 3. Chỉ một node; không có HA, Kerberos hay cam kết production. Compose bridge không publish HDFS ports ra host mặc định. HDFS dùng namespace `/bda501/<dataset>/runs/<run-id>/`; `run-id` không tái sử dụng, kể cả run dở dang. `down` giữ HDFS volume; không dọn partial data tự động.

Runtime image/version/digest thực tế và Hadoop client Spark sử dụng phải được ghi từ kiểm tra khi triển khai. Readiness cần xác nhận NameNode và DataNode; test phải chứng minh Spark ghi/đọc Parquet thật qua `hdfs://`, full-value fixture verification, failure path fail-closed, và một MovieLens accepted run mới. HDFS có authentication/permissions trong scope kiểm thử nhưng không mở cổng ra mạng không tin cậy. Không tuyên bố cross-database/HDFS transaction.
