# Đặc tả đồ án BDA501 — MovieLens Spark Ingestion

**Trạng thái:** Đặc tả đã được duyệt và triển khai. Đây là hợp đồng yêu cầu; kết quả thực thi ở docs/release-checklist.md và docs/evidence/release-summary.json.

## 1. Quyết định và mục tiêu

Thực hiện đề tài «Ingest data from MySQL, MongoDB to Spark» bằng MovieLens `ml-latest-small`: danh mục phim trong MySQL, lượt chấm trong MongoDB. Spark đọc trực tiếp hai nguồn, lưu snapshot và tạo một dòng tổng hợp cho mỗi phim. Mục tiêu học tập là ingestion đa nguồn, schema, kiểm tra toàn vẹn, phép nhóm/nối và tái lập; không chứng minh hệ thống phân tán hay hiệu năng vượt trội.

MovieLens được chọn vì hai CSV có khóa chung và câu hỏi nghiệp vụ hẹp. Không chọn bài toán giao hàng/bán hàng vì phát sinh quy tắc không cần thiết cho mục tiêu. Dữ liệu tự tạo chỉ dùng làm fixture. Hai DB là hệ nguồn mô phỏng do dự án tạo, không phải kiến trúc thật của MovieLens.

## 2. Phạm vi

- Batch toàn phần, Spark `local[2]`, một bảng `bda501.movies`, một collection `bda501.ratings`.
- Dùng Docker Compose cho hai DB và runtime seed/test/job; dữ liệu gốc và output trên host. Không cần giải thích Docker nhập môn trong tài liệu.
- Không Kafka/CDC, cluster, YARN/HDFS, ML, recommendation, dashboard, cloud hoặc xếp hạng phim.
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

`outputs/<run-id>/raw/{movies,ratings}/`: Parquet đọc trực tiếp DB. `report/movies/`: CSV bốn cột `movie_id,title,rating_count,avg_rating`, header; quy ước CSV trường avg trống là NULL, không phải 0. Group ratings trước, LEFT JOIN danh mục sau, số lượt thiếu = 0; avg giữ NULL. Kiểm toán dùng giá trị đầy đủ; định dạng báo cáo chỉ làm tròn khi hiển thị.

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
