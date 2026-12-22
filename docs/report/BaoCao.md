# 1. Introduction

## 1.1. Bối cảnh

Trong một hệ thống phân tích, dữ liệu cần kết hợp có thể được lưu ở những hệ quản trị khác nhau. Danh mục thực thể thường có cấu trúc quan hệ ổn định, trong khi các bản ghi tương tác có thể được tổ chức dưới dạng tài liệu. Khác biệt về mô hình lưu trữ, kiểu dữ liệu và giao diện truy cập khiến việc ghép hai nguồn không chỉ là một phép nối theo khóa: hệ thống còn phải bảo đảm khóa không bị biến đổi khi đọc, các dòng không bị mất và kết quả có thể truy về bộ dữ liệu đầu vào. Spark SQL cung cấp mô hình DataFrame và các phép toán quan hệ trên nguồn bên ngoài, tạo cơ sở cho một pipeline xử lý có giao diện thống nhất.[2]

Đồ án sử dụng MovieLens ml-latest-small làm tình huống minh họa. Bộ dữ liệu thể hiện tương tác chấm điểm phim và có quan hệ rõ giữa danh mục phim với các lượt chấm. Khác với một bài toán gợi ý, đồ án không dự đoán sở thích người dùng; trọng tâm là kiểm chứng đường đi của dữ liệu qua MySQL, MongoDB và Spark. MovieLens được sử dụng rộng trong giảng dạy và nghiên cứu, nhưng các bản latest là dữ liệu thay đổi theo thời gian; bởi vậy phiên bản dùng trong đồ án phải được định danh bằng manifest thay vì chỉ bằng tên bộ dữ liệu.[1][3]

## 1.2. Problem Statement

Cho danh mục phim M lưu trong MySQL và tập lượt chấm R lưu trong MongoDB, cần xây dựng một pipeline batch đọc trực tiếp cả hai nguồn, tạo snapshot Parquet và sinh báo cáo O gồm đúng một dòng cho mỗi phim. Mỗi dòng phải giữ nguyên định danh và tiêu đề, đồng thời cung cấp số lượt chấm và điểm trung bình. Phim chưa có lượt chấm vẫn phải xuất hiện với số lượt bằng 0 và điểm trung bình là NULL.

Một kết quả có đủ số dòng chưa chứng minh pipeline đúng. Chẳng hạn, ID thập phân bị cắt thành số nguyên có thể làm sai khóa mà không đổi tổng số bản ghi; tiêu đề bị trim hoặc escape sai cũng có thể giữ nguyên counts. Do đó, bài toán bao gồm cả tính đúng về số lượng, nội dung, trạng thái hoàn thành và khả năng tái lập. Giả định vận hành là hai DB không bị cập nhật trong khi ingest và đối chiếu; đồ án không giải quyết snapshot giao dịch xuyên hai hệ quản trị.

## 1.3. Motivation, mục tiêu và câu hỏi đánh giá

Động lực thực hiện là khảo sát cách kết hợp hai giao diện truy cập dữ liệu trong cùng một mô hình xử lý mà vẫn kiểm soát chất lượng tại ranh giới hệ thống. Việc chọn một bộ nhỏ, có thể đối chiếu đầy đủ, cho phép quan sát các lỗi chuyển kiểu và lỗi nối trước khi xem xét mở rộng quy mô.

Các mục tiêu được cụ thể hóa thành ba câu hỏi đánh giá. RQ1: pipeline có bảo toàn danh mục, lượt chấm và nội dung từ CSV nguồn đến DB, snapshot và report hay không? RQ2: các tình huống lỗi có được từ chối mà không để lại dấu hiệu success sai hay không? RQ3: một lần chạy lại và một clone sạch trên cùng host có tái tạo kết quả tương đương theo giá trị hay không? Đây là các câu hỏi về tính đúng và tái lập, không phải giả thuyết Spark nhanh hơn một công cụ khác.

## 1.4. Phạm vi và ý nghĩa

Phạm vi gồm full batch, Spark local[2], MySQL movies, MongoDB ratings, HDFS snapshot/report và đối chiếu độc lập. CSV chỉ phục vụ chuẩn bị nguồn và verifier riêng, không được mount vào tiến trình ingest để thay thế DB. HDFS chạy như single-node Hadoop trong Compose project cô lập; đây là lớp trung gian bền cho snapshot và report, không phải HA hay cluster chịu lỗi. Streaming, CDC, Kafka, YARN, ML, dashboard và triển khai cloud không thuộc phạm vi. Hai DB là nguồn mô phỏng được dự án tạo từ CSV, không phải kiến trúc vận hành thật của MovieLens.

Ý nghĩa của đồ án là một trường hợp có thể kiểm tra lại về ingestion đa nguồn: nguyên tắc đọc đúng nguồn, kiểm hợp đồng trước phép biến đổi mất thông tin, giữ dữ liệu chưa có tương tác và phân biệt kết quả đã kiểm với kết quả mới chỉ được tạo. Đóng góp nằm ở sự kết nối giữa thiết kế, test và bằng chứng thực thi, không phải một thuật toán tổng hợp mới.

# 2. Related Works & Theoretical Background

## 2.1. Công trình liên quan và định vị đồ án

Harper và Konstan mô tả lịch sử hình thành MovieLens, ảnh hưởng của nền tảng thu thập đến dữ liệu và những giới hạn cần cân nhắc khi sử dụng tập dữ liệu này. Điểm liên quan trực tiếp đến đồ án là dữ liệu chấm điểm phản ánh hành vi của tập người dùng tham gia, không phải mẫu đại diện ngẫu nhiên cho toàn bộ khán giả. Công trình này cung cấp bối cảnh và nguyên tắc diễn giải dữ liệu; nó không đề xuất pipeline MySQL–MongoDB của đồ án.[1]

Armbrust và cộng sự trình bày Spark SQL như sự kết hợp giữa xử lý quan hệ với giao diện lập trình của Spark. DataFrame biểu diễn dữ liệu có schema; các phép select, groupBy và join tạo kế hoạch logic, được thực thi khi có action. Đồ án vận dụng mô hình đó để đưa hai nguồn vào chung phép xử lý, nhưng không lặp lại thực nghiệm hiệu năng của bài báo. Không thể suy kết quả benchmark của công trình Spark SQL thành kết quả hiệu năng trên máy và cấu hình của đồ án.[2]

Hai hướng tiếp cận trên có vai trò khác nhau: công trình MovieLens giải thích nguồn và giới hạn của dữ liệu; công trình Spark SQL giải thích mô hình xử lý. Tài liệu connector cung cấp hợp đồng truy cập cụ thể. Đồ án kết hợp các nền tảng đã có với cơ chế seed có readiness, kiểm dữ liệu trước cast và verifier độc lập. Đây là một ứng dụng kỹ thuật có kiểm toán, không phải đề xuất thay thế các công trình nền tảng.

## 2.2. Ingestion đa nguồn và lựa chọn phương án

Trong pipeline, bước extract đọc dữ liệu từ hai DB; các bước kiểm hợp đồng, tổng hợp và nối là transform; snapshot/report là đầu ra được materialize. Việc seed CSV vào DB là khâu thiết lập nguồn thực nghiệm, không được đánh đồng với ingestion đang được đánh giá. Nếu dùng CSV trực tiếp cho Spark, chương trình vẫn có thể tạo cùng báo cáo, nhưng không kiểm được yêu cầu đọc hai DB thật.

Bảng 2.1. So sánh định tính các phương án cho phạm vi đồ án

| Phương án | Điểm phù hợp | Giới hạn đối với yêu cầu |
|---|---|---|
| CSV → Python hoặc Spark | Ít thành phần; thuận tiện kiểm expected | Bỏ qua mục tiêu đọc MySQL và MongoDB |
| DB drivers → Python thuần | Đủ cho tập nhỏ; dễ kiểm soát kiểu | Cần tự tổ chức pipeline; không kiểm mô hình DataFrame và hai Spark connector |
| DB → Spark connectors → DataFrame | Cùng giao diện quan hệ; khớp mục tiêu học phần | JVM, JAR và startup phức tạp hơn; không chứng minh nhanh hơn ở quy mô nhỏ |

Bảng trên là phân tích kiến trúc theo yêu cầu, không phải bảng kết quả thực nghiệm so sánh tốc độ. Spark được chọn vì mục tiêu học tập và tính thống nhất của giao diện xử lý, không vì dữ liệu này buộc phải dùng một nền tảng phân tán.

## 2.3. Mô hình quan hệ, aggregation và LEFT JOIN

Tập movies có một khóa movie_id duy nhất; ratings có khóa nghiệp vụ là cặp user_id/movie_id. Với một phim m, số lượt chấm cₘ là số bản ghi rating có khóa phim đó; điểm trung bình μₘ là tổng điểm chia cₘ khi cₘ lớn hơn 0. Khi không có bản ghi, trung bình không được xác định và được biểu diễn bằng NULL. NULL không đồng nghĩa với điểm 0.[6]

Điểm quan trọng trong thiết kế là group ratings trước, sau đó LEFT JOIN với toàn danh mục. Bảng tổng hợp phía ratings có nhiều nhất một dòng cho mỗi movie_id, nên phép nối không nhân bản danh mục nếu các khóa ban đầu hợp lệ. INNER JOIN sẽ loại phim chưa chấm, trong khi thay avg thiếu bằng 0 tạo một giá trị không thuộc thang điểm nguồn. Vì thế loại join và xử lý NULL là quyết định về ý nghĩa dữ liệu, không chỉ về cú pháp.[7]

## 2.4. Schema, connector và ranh giới chuyển kiểu

JDBC đưa bảng MySQL vào DataFrame thông qua driver, URL kết nối và tài khoản DB. MongoDB Spark Connector sử dụng định dạng mongodb cùng thông tin database/collection; một explicit schema giúp tránh phụ thuộc vào suy luận từ mẫu. Tuy nhiên, explicit schema không tự bảo đảm mọi phép cast giữ nguyên thông tin. [4][5] Kiểm converter thực trong regression nội bộ phát hiện BSON double có thể bị cắt nếu đọc thẳng vào IntegerType; bằng chứng nằm ở tests/unit/test_review_regressions.py, không phải kết quả được khẳng định bởi tài liệu connector.

Do đó, schema của nguồn, biểu diễn tạm lúc đọc và schema chuẩn dùng cho phép nối phải được phân biệt. Với Mongo IDs, pipeline giữ biểu diễn không mất thông tin và loại BSON gốc để kiểm int/long, tính nguyên và miền INT trước khi cast. Đây là validation tại ranh giới chuyển đổi, thay vì chỉ kiểm NULL sau khi dữ liệu đã bị thay đổi.

## 2.5. Snapshot, provenance và khả năng tái lập

Parquet là định dạng hướng cột có schema, phù hợp để lưu snapshot mà Spark có thể đọc lại độc lập. Trong đồ án, Spark ghi hai snapshot lên HDFS trong Compose, đọc lại và kiểm schema/count/value trước khi cấp DataFrame cho phép biến đổi. Report CSV canonical cũng được ghi và đọc lại từ HDFS; bản trên host chỉ là export tiện dụng được so byte với bản canonical. Không có thực nghiệm trong đồ án chứng minh tỷ lệ nén hay tốc độ của Parquet tốt hơn một định dạng khác.[8]

Manifest và run ID giải quyết hai lớp truy nguyên khác nhau. Manifest định danh bộ bytes nguồn; run ID định danh một lần xử lý không được ghi đè, kể cả khi cùng run ID được thử từ một thư mục output khác. Snapshot/report canonical nằm trong named volumes của đúng Compose project; `down` dừng containers nhưng giữ volumes. Compose hỗ trợ cô lập mạng và cấu hình các thành phần, nhưng không thay thế kiểm tra rằng clone thật sự dùng secrets, volumes và output mới.[10]

# 3. Data

## 3.1. Nguồn gốc và đặc điểm

Dữ liệu lấy từ bản ZIP MovieLens ml-latest-small do GroupLens công bố. Bộ dữ liệu này có kích thước thuận tiện cho minh họa và kiểm toán đầy đủ. Do latest không phải bản lưu trữ bất biến, mô tả “ml-latest-small” chưa đủ để xác định dữ liệu thực nghiệm; đồ án lưu checksum ZIP và từng file, thời điểm tải cùng README điều kiện sử dụng.[3][12]

Bản đã phân tích có 9.742 phim, 100.836 lượt chấm và 610 người dùng phân biệt. Khoảng timestamp của ratings là 1996-03-29 đến 2018-09-24 (UTC). Timestamp này mô tả thời điểm tương tác trong dữ liệu, không phải thời điểm dự án tải hoặc chạy Spark. Genres, tags, links và timestamp không tham gia báo cáo nghiệp vụ; timestamp chỉ được khảo sát để mô tả nguồn.

Batch được định danh tại docs/evidence/hdfs-accept-20261222-b/source.json, trường archive_sha256; manifest cũng ghi checksum từng CSV và thời điểm thu thập. Đây là đường truy nguyên bản bytes đã dùng, không phải xác nhận dữ liệu latest trên web luôn giữ nguyên.

## 3.2. Cấu trúc và định dạng

Bảng 3.1. Các trường được sử dụng và ánh xạ giữa nguồn

| CSV / trường | Nơi lưu sau seed | Kiểu chuẩn | Vai trò |
|---|---|---|---|
| movies.movieId | MySQL movies.movie_id | INT dương, duy nhất | Khóa danh mục / khóa nối |
| movies.title | MySQL movies.title | VARCHAR(512), utf8mb4 | Tiêu đề giữ nguyên |
| ratings.userId | Mongo ratings.user_id | BSON int/long trong miền INT | Thành phần khóa lượt chấm |
| ratings.movieId | Mongo ratings.movie_id | BSON int/long trong miền INT | Tham chiếu logic đến phim |
| ratings.rating | Mongo ratings.rating | Double, thang 0,5–5,0 | Giá trị tổng hợp |

CSV được đọc bằng parser hỗ trợ quoting, thay vì split theo dấu phẩy. Một title có dấu phẩy hoặc dấu nháy là một giá trị của cột, không phải nhiều cột. Ký tự Unicode và khoảng trắng đầu/cuối của title phải được giữ khi đi qua DB, Parquet và report. Chỉ từ chối title thiếu, rỗng theo nghĩa nội dung hoặc vượt giới hạn; không tự chuẩn hóa title để làm đẹp dữ liệu.[9]

Bảng 3.2. Profile trên bản CSV thực tế

| Thuộc tính | Giá trị quan sát |
|---|---|
| Số phim / số lượt chấm / số users | 9.742 / 100.836 / 610 |
| Khóa phim trùng / cặp user–movie trùng | 0 / 0 |
| Rating mồ côi | 0 |
| Phim có rating / chưa có rating | 9.724 / 18 |
| Số rating/phim: mean / median / P90 / max | 10,35 / 3 / 27 / 329 |
| Mức điểm hợp lệ | 0,5 đến 5,0 theo bước 0,5 |

Mean/median/P90/max ở Bảng 3.2 tính trên toàn bộ danh mục, gồm cả phim có count 0. P90 dùng nội suy tuyến tính giữa hai vị trí kề tại chỉ số (n−1)×0,90 trong dãy count tăng dần, đúng quy tắc của analyze_data.py.

## 3.3. Thu thập, kiểm tra và tiền xử lý

Quy trình thu thập tải ZIP qua HTTPS có xác minh TLS, kiểm các entry cần thiết và giới hạn kích thước trước khi công bố artifact. Downloader từ chối ghi đè dữ liệu đã có. Profile kiểm header, ID nguyên dương, miền rating và bước điểm, title, duplicate và orphan. Record CSV có delimiter nhưng toàn trường rỗng bị từ chối; nó khác với dòng trắng vật lý được parser CSV bỏ qua. Trong run ingest, CSV không được mount vào Spark-job: dữ liệu được đọc từ hai DB, materialize vào HDFS và đối chiếu với CSV chỉ trong verifier độc lập.

Trong bản sử dụng, các kiểm tra hợp đồng đều đạt mà không cần xóa dòng, nội suy điểm, deduplicate hoặc điền giá trị thiếu. Vì vậy, “làm sạch” trong đồ án chủ yếu là kiểm soát và từ chối dữ liệu sai; không có quy trình sửa dữ liệu hàng loạt được ngầm thực hiện. Các bước tiền xử lý áp dụng là lựa chọn cột, ánh xạ tên và kiểu theo hợp đồng, cùng tạo index/khóa tại DB. Việc không tự sửa giúp đối chiếu đầy đủ giữa CSV và nguồn mô phỏng có ý nghĩa.

## 3.4. Phân bố và giới hạn diễn giải

![Phân bố rating](../assets/academic/rating_distribution.png)
Hình 3.1. Phân bố lượt chấm theo mức điểm.

Nguồn: tính từ ratings.csv của manifest đã ghi; không sử dụng số ước lượng trên trang tải để vẽ.

Mức điểm xuất hiện nhiều nhất là 4,0, với 26.818 lượt chấm. Phân bố không đều cho thấy trung bình của dữ liệu phản ánh hành vi chấm đã quan sát, không phải một thang điểm được lấy mẫu cân bằng. Biểu đồ phục vụ hiểu dữ liệu và kiểm các mức giá trị; nó không chứng minh phim tốt hoặc hệ gợi ý chính xác.

![Phân bố mức độ phủ](../assets/academic/coverage_distribution.png)
Hình 3.2. Phân bố số lượt chấm trên mỗi phim.

Nguồn: tính từ movies.csv và ratings.csv; mỗi phim thuộc đúng một khoảng, có giữ nhóm 0.

Median 3 thấp hơn mean 10,35 gợi ý phân bố lệch phải, phù hợp với biểu đồ: nhiều phim có ít lượt, trong khi một số phim có nhiều hơn. Mức phủ danh mục là 99,815%, nhưng 18 phim không có lượt chấm vẫn là các dòng hợp lệ phải bảo toàn. Chính nhóm nhỏ này phân biệt một LEFT JOIN đúng với một pipeline chỉ trả các phim đã được chấm.

Giới hạn dữ liệu gồm: tập người dùng tự chọn tham gia, danh mục/tương tác không đại diện đầy đủ thị trường và sự thay đổi của bản latest. Đồ án không khai thác định danh để suy luận con người thật. Điều kiện tái sử dụng phải theo README nguồn, ghi nhận Harper–Konstan và không hàm ý GroupLens bảo trợ kết quả.[1]

# 4. System Design & Architecture

## 4.1. Yêu cầu chức năng và phi chức năng

Bảng 4.1. Yêu cầu và tiêu chí kiểm chứng

| ID | Yêu cầu | Tiêu chí / bằng chứng |
|---|---|---|
| FR1 | Đọc MySQL và MongoDB thật | Hai connector thực hiện action; ingest không có CSV mount |
| FR2 | Chỉ seed nguồn trống | Chạy lại bị từ chối; dữ liệu cũ không đổi |
| FR3 | Kiểm dữ liệu đầu vào | Từ chối cast mất thông tin, NULL sai, duplicate/orphan |
| FR4 | Lưu snapshot/report canonical trên HDFS | Đọc lại Parquet và CSV canonical; đủ một dòng/phim, bốn cột; export bytes khớp |
| FR5 | Quản lý trạng thái run | ID không ghi đè; run lỗi không có metrics success |
| FR6 | Đối chiếu độc lập | So nội dung CSV–MySQL–MongoDB–HDFS Parquet/report canonical/export; expected bằng Python |
| NFR1 | Tái lập có kiểm soát | Clone/namespace/secrets/volumes/output mới trên cùng host |
| NFR2 | Phân quyền và tránh lộ secrets | Spark read-only, DB không publish port, log kiểm secret |
| NFR3 | Khả năng kiểm toán/bảo trì | Module tách trách nhiệm; evidence gắn run và source ID |

Không đặt một ngưỡng latency hoặc throughput tùy ý vì đồ án chưa có yêu cầu dịch vụ và không được thiết kế làm benchmark. “Ổn định” được đánh giá có giới hạn qua hành vi chạy lặp và kịch bản lỗi xác định, không bằng một xác suất sẵn sàng suy từ vài lần chạy.

## 4.2. Kiến trúc tổng thể và luồng dữ liệu

![Kiến trúc hệ thống](../assets/academic/architecture.png)
Hình 4.1. Kiến trúc và luồng dữ liệu.

Nguồn: thiết kế của đồ án. Verifier là tiến trình kiểm toán riêng, không phải nguồn nghiệp vụ thứ ba.

Hệ thống được chia thành chuẩn bị nguồn, ingest/xử lý và kiểm toán. Seed-job có quyền ghi để thiết lập MySQL movies và MongoDB ratings. Spark-job chỉ được đọc hai DB; nó ghi snapshot Parquet vào HDFS, đọc lại các snapshot đó rồi mới transform, ghi report canonical lên HDFS và xác minh read-back trước khi công bố success. Verifier là tiến trình riêng: ngoài việc so DB và CSV nguồn, nó đọc HDFS Parquet/report trực tiếp, kiểm toàn bộ giá trị, schema, hash và bản export trên host. Sự phân tách này ngăn việc pipeline vô tình đọc trực tiếp CSV hoặc xác minh chỉ bằng counts mà vẫn tạo một báo cáo có vẻ đúng.

Run chuẩn: base URI `hdfs://namenode:9000/bda501/`.

Run-relative path: `movielens/runs/hdfs-accept-20261222-b/`.

Snapshots: `raw/movies/` và `raw/ratings/`.

Report canonical: `report/movies/`. Các đường dẫn gốc lấy từ metrics/provenance của accepted run, không ghép từ Docker tag.

MySQL, MongoDB, NameNode và DataNode chạy trong mạng Compose riêng, không publish port ra host; mỗi project có HDFS named volumes riêng. HDFS là một NameNode và một DataNode, không có HA, replication dự phòng hay bảo đảm chịu lỗi node. Thư mục host output là bind mount cho lifecycle/evidence và bản report tiện dụng; raw snapshots chuẩn không được chép ra host. Cấu hình tài khoản lấy từ .env cục bộ được Git ignore; entry point ánh xạ UID/GID rồi hạ quyền trước khi chạy job. Thiết kế phục vụ demo local, không được coi là thay thế quản trị secrets hoặc TLS cho production.

## 4.3. Module và tương tác

Bảng 4.2. Phân chia trách nhiệm trong mã nguồn

| Module | Trách nhiệm chính | Không chịu trách nhiệm |
|---|---|---|
| profile_data / download_data | Thu thập, kiểm CSV, manifest | Tính báo cáo Spark |
| seed | Ghi hai nguồn và readiness | Giao dịch nguyên tử xuyên DB |
| config / sources | Run config, read credentials, hai readers | Quyết định kết quả nghiệp vụ |
| contracts | Kiểm schema và ràng buộc dữ liệu | Tự sửa bản ghi sai |
| transforms | Group ratings, LEFT JOIN, invariant report | Đọc CSV hoặc secrets |
| storage | Explicit HDFS URI, exclusive run marker, Parquet/report read/write | Tự xóa partial run |
| pipeline | Run lifecycle, HDFS snapshot/read-back, report/audit/metrics | Benchmark nhiều cấu hình |
| verifier | Expected độc lập; so CSV, DB, HDFS Parquet/report và export | Thay thế nguồn của ingest |

MySQL thực thi khóa chính trên danh mục; MongoDB có unique index trên cặp user_id/movie_id. Quan hệ movie_id giữa hai DB chỉ là quan hệ logic, không có foreign key được một DB duy nhất thực thi xuyên nguồn. Vì thế Spark còn phải kiểm orphan sau đọc. Các marker readiness là metadata điều khiển, không thêm một tập nghiệp vụ mới vào phép tổng hợp.

## 4.4. Readiness, lifecycle và lựa chọn kiến trúc

Seeder kiểm hai file trước khi ghi; nếu một nguồn đã có dữ liệu thì từ chối. Sau khi đối chiếu giá trị đã seed, hai DB lưu marker có cùng dataset, source ID và counts ở trạng thái ready. MySQL transaction và MongoDB ordered batches không tạo distributed transaction: lỗi giữa chừng có thể để lại prefix MongoDB với marker pending. Cơ chế readiness giúp từ chối nguồn chưa hoàn tất, không biến việc seed thành atomic xuyên DB.

![Lifecycle run](../assets/academic/lifecycle.png)
Hình 4.2. Vòng đời run và công bố trạng thái.

Nguồn: thiết kế của đồ án; đối chiếu với regression tests về terminal publication.

Mỗi run được claim bởi một marker `_RESERVED` tạo trên HDFS với overwrite disabled; path cũ hoặc cạnh tranh đều bị từ chối và không tự xóa. Sau running, pipeline đọc/kiểm nguồn, ghi/đọc snapshot, tạo report canonical trên HDFS và xác minh giá trị/hash, hoàn tất Spark do nó sở hữu rồi công bố terminal state và metrics. Nếu một thao tác thất bại, success metrics không được để lại; partial HDFS artifacts giữ lại làm bằng chứng. Bảo đảm phụ thuộc filesystem hoạt động bình thường; đây không phải transaction xuyên DB/HDFS hoặc commit log có phục hồi sau mọi kiểu crash.

Lựa chọn snapshot làm tăng I/O nhưng cho phép replay phép tổng hợp và kiểm nội dung mà không tiếp tục phụ thuộc DB. Lựa chọn full batch giữ thiết kế đơn giản và dễ đối chiếu, đổi lại không xử lý cập nhật gia tăng. Những đánh đổi này khớp câu hỏi về tính đúng/tái lập của đồ án hơn một kiến trúc streaming lớn nhưng thiếu bằng chứng end-to-end.

# 5. Methodology & Implementation

## 5.1. Mô hình xử lý và công thức

Ký hiệu M là tập phim sau kiểm hợp đồng; R là tập lượt chấm hợp lệ; O là báo cáo. Với mỗi phim m thuộc M, cₘ đếm các r thuộc R có movie_id bằng m; sₘ là tổng rating tương ứng. Từ đó:

$$ cₘ = |{r ∈ R : r.movie_id = m.movie_id}|                 (5.1) $$

$$ sₘ = ∑ r.rating, với r ∈ R và r.movie_id = m.movie_id      (5.2) $$

$$ μₘ = sₘ / cₘ nếu cₘ > 0;  μₘ = NULL nếu cₘ = 0          (5.3) $$

Đầu ra là LEFT JOIN của M với bảng tổng hợp (movie_id, cₘ, μₘ). Chỉ rating_count thiếu được điền 0; avg_rating thiếu được giữ NULL. Công thức không dùng genres, timestamp hoặc thông tin cá nhân. Do thang rating có bước 0,5 nhưng số lượt khác nhau, trung bình có thể là số thập phân dài; artifact không làm tròn để tránh thay đổi giá trị kiểm toán.

Ba bất biến được dùng để đánh giá bảo toàn: |O| = |M|; movie_id trong O là duy nhất; ∑ cₘ = |R|. Các bất biến là điều kiện cần, không đủ: một report vẫn có thể sai title hoặc average mà thỏa cả ba. Vì vậy phương pháp còn kiểm nội dung độc lập từng dòng.

## 5.2. Thiết lập runtime và đọc hai nguồn

Bảng 5.1. Phiên bản runtime ghi trong evidence

| Thành phần | Phiên bản đã quan sát |
|---|---|
| Python / OpenJDK | 3.12.16 / 17.0.21.1 |
| Spark / Scala | 3.5.10 / 2.12.18 |
| MySQL / MongoDB | 8.4.13 / 8.0.40 |
| MySQL Connector/J | 9.7.0 |
| Mongo Spark Connector | 10.7.0, artifact Scala _2.12 |
| Spark Hadoop client / HDFS server | 3.3.4 / Hadoop 3.4.3, server image pin theo digest |

Runtime được build thành image với các JAR và phụ thuộc bắc cầu cần thiết. JDBC reader khai báo driver và schema cột movies; Mongo reader chỉ định collection cùng schema tạm để bảo toàn IDs trước cast. Việc đóng JAR lúc build tách điều kiện mạng lúc demo khỏi bước ingest, nhưng không miễn yêu cầu kiểm tương thích Java/Spark/Scala/connector.[4][5]

Môi trường thực nghiệm sử dụng Java 17; phạm vi kiểm chứng tương thích giới hạn ở cấu hình Bảng 5.1. Phần code được tổ chức theo module ở Bảng 4.2; wrapper project.sh thống nhất lệnh thao tác, trong khi test chạy source mount và CLI sử dụng package đã build.

## 5.3. Kiểm hợp đồng trước và sau materialization

Profile kiểm CSV trước seed. Trong pipeline, ID Mongo phải có kiểu BSON int/long trong miền INT và không mất phần lẻ trước phép cast chuẩn. DataFrame tiếp tục được kiểm schema, NULL, khóa dương, duplicate, orphan, rating range và counts theo metadata. Việc kiểm lại sau đọc cần thiết vì ràng buộc DB hoặc index không thể chứng minh toàn bộ dữ liệu qua connector vẫn giữ đúng nội dung.

DataFrame nguồn được persist trong phạm vi run để hạn chế các lần action đọc lại DB. Sau khi ghi Parquet, pipeline đọc snapshot và áp dụng kiểm hợp đồng một lần nữa. Kết quả report được đọc lại bằng CSV parser chuẩn. Cấu hình CSV writer phải chọn escape phù hợp và không trim whitespace; hai vấn đề này đã được phát hiện bằng title thật chứ không chỉ kiểm số dòng.[11]

## 5.4. Verifier độc lập và điều kiện công nhận kết quả

Expected được tính bằng Python chuẩn: duyệt ratings để lập số lượt/tổng điểm theo movie_id, sau đó ghép với toàn movies. Hàm expected không gọi lại hàm aggregation Spark. Mục đích là giảm khả năng hai bên cùng lặp lại một lỗi trong cùng logic. Title và count so exact; average dùng sai số tuyệt đối không quá 10⁻⁹ và kiểm riêng tính tương đương NULL.

Verifier ngoài pipeline mở Spark để đọc Parquet snapshot canonical trên HDFS, kiểm schema/type và so toàn bộ giá trị với CSV cùng MySQL/MongoDB. Nó đọc report canonical trực tiếp từ HDFS, kiểm nội dung bằng arithmetic Python độc lập, so byte-for-byte với host export, hash và immutability. Với bộ nhỏ, phép collect về driver cho một đối chiếu đầy đủ và dễ kiểm tra. Chi phí bộ nhớ tăng theo dữ liệu và không phù hợp khi mở rộng lớn; phương pháp này được chọn trong giới hạn đồ án, không nhận là bộ kiểm toán phân tán.

## 5.5. Các vấn đề kỹ thuật và giải pháp

Ba nhóm lỗi tiêu biểu thể hiện ý nghĩa của kiểm tại ranh giới. Thứ nhất, converter Mongo có thể cắt ID double thành integer; kiểm sau cast không còn nhìn thấy lỗi gốc, nên validation được chuyển lên trước phép cast mất thông tin. Thứ hai, một lỗi ghi terminal state hoặc shutdown có thể xuất hiện sau khi metrics đã ghi success; thứ tự công bố được sửa để success là bước cuối và lỗi thu hồi marker. Thứ ba, profile từng bỏ record toàn trường rỗng nhưng seeder không bỏ; hai bên hiện dùng chung parser và từ chối trước kết nối DB.

Vòng audit tiếp theo còn chặn header CSV trùng, row thiếu/dư trường, ID/count float hoặc bool và readiness metadata sai kiểu/cardinality. Verification lỗi thu hồi passed cũ, kể cả lỗi checksum preflight; report bytes được gắn digest và runtime image được pin trước chạy. Các regression và lần acceptance mới tại docs/review/audit-v2.md là bằng chứng của các sửa này.

Ngoài ra, title chứa quote và khoảng trắng cho thấy một CSV writer tạo được file chưa chắc tạo đúng giá trị cho parser khác. Regression dùng chính Spark writer và Python DictReader để kiểm round-trip. Các giải pháp trên ưu tiên từ chối rõ ràng và bảo toàn dữ liệu, thay vì sửa dữ liệu âm thầm để kết quả nhìn hợp lệ.

# 6. Testing & Experimental Setup

## 6.1. Phần cứng, phần mềm và cấu hình

Bảng 6.1. Môi trường quan sát trên host thực nghiệm

| Thuộc tính | Cấu hình / phạm vi quan sát |
|---|---|
| CPU | Intel(R) Core(TM) i5-8265U CPU @ 1.60GHz |
| CPU logic / RAM vật lý hệ thống | 8 / 15,50 GiB |
| Kiến trúc / Linux kernel | x86_64 / 7.0.0-44-generic |
| Docker / Compose | Docker version 29.1.3, build 29.1.3-0ubuntu3~24.04.2 / 2.40.3+ds1-0ubuntu1~24.04.1 |
| Spark master | local[2], một host, không phải hai node |
| HDFS runtime | Compose single-node Hadoop 3.4.3; persistent volumes theo project, không HA |
| Nguồn | Full batch, hai DB giữ bất biến khi đối chiếu |

Run chuẩn: `hdfs-accept-20261222-b`.

Full HDFS URI và image SHA-256 pin được lưu trong metrics/provenance.

HDFS server tag: `ghcr.io/apache/hadoop:3.4.3`; Spark Hadoop client: `3.3.4`.

Địa chỉ nội bộ thuộc Compose project, không phải HDFS host.

Thông tin phần cứng được đọc lại trên host; nó không phải phép đo CPU/RAM peak trong các run đã lưu. Image nền/DB và dependencies được pin/ghi phiên bản, nhưng các gói apt/build tooling chưa có snapshot mirror, nên không tuyên bố mọi build tương lai giống nhau từng byte. Không thu thập đủ dữ liệu để đưa ra giới hạn tài nguyên tối thiểu có bảo đảm.

## 6.2. Thiết kế kiểm thử theo lớp

Unit tests kiểm parser, config, hợp đồng, transform, verifier và lỗi terminal bằng fault injection. Integration tests làm việc với MySQL/Mongo/HDFS thật trong namespace fixture để kiểm seed, reservation cạnh tranh, snapshots và report canonical. E2E kiểm chuỗi seed/ingest/report cùng các tình huống sử dụng sai. Acceptance ở host dừng thật từng DB và HDFS node, kiểm permission/stale path, exit khác 0 và không tạo success mới rồi khôi phục dịch vụ. Fixtures nhỏ giúp xác định expected chính xác; MovieLens dùng cho đối chiếu đầy đủ ở quy mô thực của bài.

Bảng 6.2. Các lớp test case và kết quả mong đợi

| Nhóm | Dữ liệu / tình huống | Tiêu chí đánh giá |
|---|---|---|
| TC01 | Fixture 3 phim, 3 ratings, 1 chưa chấm | (1,2,4.5), (2,1,2.5), (3,0,NULL) và đúng title |
| TC02 | Danh mục rỗng / ratings rỗng | Từ chối danh mục rỗng; giữ đủ phim khi ratings rỗng |
| TC03 | ID sai, fractional BSON, NULL | Không cast mất phần lẻ; lỗi trước snapshot hợp lệ |
| TC04 | Duplicate/orphan/rating ngoài thang | Từ chối, không tự drop/dedupe |
| TC05 | Quote/Unicode/whitespace, record rỗng | Round-trip title exact; record sai bị từ chối trước DB |
| TC06 | Seed lần hai hoặc lỗi giữa Mongo batch | Không ghi đè; nguồn partial không được ready |
| TC07 | DB hoặc NameNode/DataNode dừng, credential sai, marker pending | Exit khác 0; không success metrics mới |
| TC08 | Run ID cũ/cạnh tranh hoặc path traversal | Từ chối; không đổi run thành công hoặc xóa HDFS path |
| TC09 | Ghi terminal state/metrics hoặc shutdown lỗi | Failed, failure artifact và không để success sai |
| TC10 | Report cố ý sai title/avg nhưng counts đúng | Verifier phải phát hiện |
| TC11 | MovieLens chạy lặp và clone mới | Report bằng theo khóa, counts/title exact, avg tolerance |

Fault injection cho lifecycle sử dụng Spark thật và output thật, chỉ thay DB adapters bằng DataFrame nhỏ để cô lập lỗi filesystem/shutdown. Các test đó không thay thế integration connector; chúng kiểm một ranh giới lỗi khác. Partial-seed test là opt-in vì cố ý tạo nguồn dở dang và chỉ được chạy trong namespace mới.

## 6.3. Evaluation Metrics và điều kiện tái lập

Các chỉ tiêu chính là số dòng bảo toàn, uniqueness, tổng count, số orphan/duplicate/null sai, mức phủ danh mục và sai khác nội dung so expected. Báo cáo kết quả test phân biệt passed với skipped; một test bị skip không được tính như đã chạy thành công. Với output, điều kiện so là title/count exact, average abs_tol = 10⁻⁹ và NULL tương đương.

Hai run cùng nguồn được dùng để kiểm tính lặp lại theo giá trị. Khoảng thời gian trong metrics đo từ lúc reserve run đến sau shutdown của Spark do pipeline sở hữu, trước công bố terminal artifacts. Nó không phải toàn bộ vòng đời CLI hoặc độ trễ riêng connector. Không có baseline Python thuần, cấu hình cluster, cold/warm-cache chuẩn hóa hay nhiều lần lặp để ước lượng phân phối thời gian; do đó không tiến hành kiểm định hiệu năng giữa phương pháp.

Reproduction dùng clone local sạch, secrets mới, download mới, namespace/volumes/output riêng. Docker layer cache có tái sử dụng và được ghi rõ. Phạm vi kết luận là cùng Linux host, không phải đã chạy trên máy mọi thành viên, Windows/macOS hoặc build hoàn toàn không cache. README và scripts là điều kiện thực hiện lại, không thay một log chạy thật.

# 7. Results & Analysis

## 7.1. Các chức năng đã hoàn thành và đối chiếu dữ liệu

Run được chọn làm bằng chứng là hdfs-accept-20261222-b, đối chiếu với run lặp hdfs-accept-20261222-c. Source revision/package fingerprint và image content identity của runtime được ghi theo chính run, không dùng HEAD hiện tại để gán lại nguồn gốc cho một run cũ. Bảng 7.1 phân biệt profile CSV, dữ liệu DB/HDFS đã đọc và report canonical; sự khớp được kiểm bằng các phép đọc và so giá trị, không phải chép expected vào mọi cột.

Bảng 7.1. Bảo toàn dữ liệu qua các lớp

| Chỉ tiêu | CSV / profile | DB–HDFS Parquet / report canonical đã kiểm |
|---|---|---|
| Số phim | 9.742 | 9.742 snapshot; 9.742 report rows |
| Số ratings | 100.836 | 100.836 snapshot; tổng rating_count bằng 100.836 |
| Users phân biệt | 610 | 610 |
| Phim chưa chấm | 18 | 18, count 0 và avg NULL |
| Nội dung | Giá trị nguồn | So đầy đủ CSV–MySQL–MongoDB–HDFS Parquet/report canonical và export: passed |

Kết quả trả lời RQ1 trong điều kiện nguồn bất biến: danh mục không bị co lại theo tập phim có tương tác và các lượt chấm được bảo toàn. Việc 18 phim chưa chấm vẫn tồn tại có ý nghĩa hơn một tổng count đúng đơn lẻ, vì nó trực tiếp kiểm quyết định LEFT JOIN. Title được so exact còn kiểm việc truyền chuỗi qua các định dạng khác nhau.

Bảng 7.2. Ví dụ đối chiếu nội dung; chỉ làm tròn average khi hiển thị

| movie_id / title | rating_count | avg_rating |
|---|---|---|
| 1 / Toy Story (1995) | 215 | 3,9209302326 |
| 2 / Jumanji (1995) | 110 | 3,4318181818 |
| 1076 / Innocents, The (1961) | 0 | NULL |

Các ví dụ không được dùng như bảng xếp hạng. Số lượt cho biết mức tương tác quan sát, không chứng minh độ hay; hai giá trị trung bình dựa trên cỡ mẫu khác nhau nên không được diễn giải như độ tin cậy ngang nhau. Verifier thực tế kiểm toàn bộ bộ nhỏ, không chỉ ba hàng minh họa trong báo cáo.

## 7.2. Kết quả test và ý nghĩa của lỗi được phát hiện

![Test results](../assets/academic/test_results.png)
Hình 7.1. Số test passed theo cấp kiểm thử.

Nguồn: test-summary.json của bộ acceptance; test integration opt-in skipped được ghi riêng, không gộp vào passed.

Kết quả suite được ghi là 165 unit, 8 integration và 4 E2E passed; 1 test opt-in skipped. Partial-seed được chạy riêng trong namespace chủ đích và passed. Các kịch bản dừng từng DB đều trả exit lỗi và không tạo metrics success mới. Đây là bằng chứng cho RQ2 đối với các lỗi đã thiết kế, không phải bằng chứng đã bao phủ mọi loại crash hoặc sự cố hạ tầng.

Các lỗi được phát hiện trong quá trình thực hiện cho thấy tại sao kiểm nội dung cần thiết: converter có thể biến đổi ID mà counts vẫn đúng; writer có thể trim title; terminal-state failure có thể tạo dấu hiệu thành công mâu thuẫn. Regression tái hiện điều kiện lỗi trước khi sửa, sau đó chạy lại suite và pipeline. Một kết quả xanh có ý nghĩa khi test thực sự đi qua ranh giới gây lỗi; mock converter hoặc chỉ kiểm exception sẽ không đủ cho những trường hợp này.

## 7.3. Quan sát thời gian và tính lặp lại

![Run intervals](../assets/academic/run_intervals.png)
Hình 7.2. Khoảng thời gian xử lý ghi trong metrics.

Nguồn: hai timestamp trong metrics của từng run; đơn vị giây. Đây không phải benchmark throughput hoặc thời gian toàn CLI.

Bảng 7.3. Hai quan sát cùng nguồn trên một host

| Run | Khoảng thời gian ghi nhận | Kết quả đối chiếu |
|---|---|---|
| hdfs-accept-20261222-b | 33,852 giây | Success; toàn giá trị passed |
| hdfs-accept-20261222-c | 32,972 giây | Success; bằng run chuẩn theo tiêu chí đã nêu |

Hai khoảng đo trong lần quan sát này không đủ để ước lượng độ ổn định thống kê. Các chi phí startup JVM, nhiều action kiểm hợp đồng, I/O snapshot và trạng thái cache đều có thể ảnh hưởng. Do chưa tách chi phí từng phase, không thể kết luận JDBC hay MongoDB là bottleneck; cũng không thể suy ra Spark nhanh hơn Python từ dữ liệu này.

RQ3 được hỗ trợ bởi so logic report giữa hai run và log reproduction từ clone mới. Kết luận về tái lập giới hạn ở cùng host với cache build được công khai. Những kết quả này chứng minh tính nhất quán của phép xử lý và hướng dẫn chạy, không chứng minh khả năng chịu tải nhiều người dùng hoặc sẵn sàng dài hạn.

## 7.4. Mức độ đáp ứng yêu cầu

FR1–FR6 được nối với các kiểm connector, seed, contract, snapshot/report, lifecycle và verifier trong test/evidence. NFR1 có bằng chứng clone cùng host; NFR2 có tách tài khoản, mạng private và quét secret; NFR3 có module tách trách nhiệm và artifact truy nguyên. Audit lại toàn dự án được trình bày trong tài liệu kiểm tra kèm theo, bao gồm cả chênh lệch với plan thay vì chỉ đánh dấu hoàn thành.

Mức độ đáp ứng được đánh giá theo từng yêu cầu, không suy từ tổng số test passed. Một test có thể kiểm nhiều điều kiện, trong khi một yêu cầu có thể cần cả test, cấu hình deployment và log chạy thật. Vì vậy ma trận truy vết phải chỉ ra loại bằng chứng tương ứng và giữ rõ những điều chưa được kiểm.

Bảng 7.4. Truy vết câu hỏi và yêu cầu đến bằng chứng thực nghiệm

| Câu hỏi / yêu cầu | Chỉ tiêu và kết quả | Artifact kiểm chứng |
|---|---|---|
| RQ1; FR1, FR3–FR4 | CSV–MySQL–MongoDB–HDFS Parquet/report toàn giá trị passed; giữ 18 phim zero | verification.json, metrics.json của run chuẩn |
| RQ2; FR2, FR5–FR6 | Lỗi nguồn/seed/lifecycle/schema bị từ chối; verification không giữ pass cũ | fixture/acceptance.log; partial-seed-final.log; test_audit_gate_regressions.py |
| RQ3; NFR1 | Run lặp tương đương; clone cùng host passed | accepted-run.json; reproducibility.json và .log |
| NFR2–NFR3 | Accounts tách quyền, mạng private; secret scan; runtime truy nguyên | compose.yaml; fixture/test-summary.json; software-versions.json của run chuẩn |

Các artifact run chuẩn nằm trong docs/evidence/hdfs-accept-20261222-b/; các artifact fixture/reproduction/accepted nằm dưới docs/evidence/. Regression ở tests/unit/. Runtime revision là 44102b53c760 và run lặp là hdfs-accept-20261222-c; bảng không xem test skipped là kết quả đã chạy.

# 8. Critical Discussion

## 8.1. Đóng góp và điểm mạnh

Đóng góp chính là một pipeline có chuỗi bằng chứng liên tục: manifest định danh dữ liệu; seed/read accounts phân vai; HDFS giữ snapshot đã đọc và report canonical; verifier đọc lại, kiểm values/hash bằng arithmetic độc lập; run ID và terminal state bảo vệ khỏi ghi đè hoặc công nhận output dở dang. Dữ liệu vừa đủ nhỏ để so đầy đủ giúp các kết luận về bảo toàn giá trị có cơ sở mạnh hơn một minh họa chỉ đếm bản ghi.

Điểm mạnh khác là thiết kế test xuất phát từ lỗi có thể xảy ra ở ranh giới. Phân biệt kiểu gốc và kiểu sau cast, kiểm CSV round-trip bằng parser khác writer và fault-inject terminal publication đều hướng tới hành vi quan sát được. Tuy vậy, sự độc lập của verifier cũng có giới hạn: nó dùng cùng một bản nguồn và cùng các giả định nghiệp vụ, nên không xác nhận nguồn MovieLens phản ánh đầy đủ hiện thực bên ngoài.

## 8.2. Trade-offs của thiết kế

Bảng 8.1. Lợi ích và chi phí của các quyết định chính

| Quyết định | Lợi ích cho mục tiêu | Chi phí / điều kiện áp dụng |
|---|---|---|
| Hai DB nguồn mô phỏng | Kiểm hai connector và mô hình lưu trữ | Tăng cấu hình; không là khuyến nghị kiến trúc cho mọi ứng dụng |
| Full batch + local[2] | Đơn giản, dễ tái hiện/kiểm toán | Không đánh giá incremental hoặc scale-out |
| HDFS snapshot trước transform | Read-back, kiểm độc lập và replay từ bản đã đọc | Thêm ghi/đọc; single-node không có HA |
| Reject thay vì tự sửa | Không âm thầm đổi ý nghĩa dữ liệu | Người dùng phải xử lý nguồn sai có chủ đích |
| Verifier toàn bộ trên driver | Expected rõ, so nội dung đủ cho tập nhỏ | Tốn RAM và không scale tuyến tính vô hạn |
| BSON int/long cho IDs | Tránh cắt double trước kiểm | Nguồn dùng whole-valued double phải có hợp đồng chuyển đổi khác |
| Ready markers ở hai DB | Chặn nguồn seed dở dang phổ biến | Không transaction xuyên DB hay chữ ký chống nguồn độc hại |

Những lựa chọn này nhất quán với mục tiêu học phần: ưu tiên tính đúng có thể chứng minh hơn một kiến trúc nhiều thành phần nhưng thiếu phép kiểm. Tuy nhiên, “phù hợp đồ án” không đồng nghĩa “phù hợp production”. Khi thay giả định, lợi ích và chi phí phải được đánh giá lại thay vì mở rộng bằng cách tăng tài nguyên đơn thuần.

## 8.3. Hạn chế, vấn đề chưa giải quyết và đe dọa tính hợp lệ

Tính hợp lệ nội tại phụ thuộc vào việc giữ nguồn bất biến. Hai marker trước/sau không phát hiện được mọi thay đổi dữ liệu đồng thời nếu bên ghi không đổi marker. Pipeline không có một transaction đọc xuyên MySQL và MongoDB; vì vậy các bài toán đòi hỏi snapshot nhất quán tại một thời điểm cần cơ chế phiên bản hóa hoặc điều phối khác.

Tính hợp lệ bên ngoài bị giới hạn bởi một bộ dữ liệu nhỏ, một host và ít run. Chưa có thực nghiệm nhiều kích thước, tải đồng thời, hệ điều hành khác hoặc recovery sau mất điện. Chưa đo peak RAM/CPU hoặc phân rã chi phí theo stage. Bảng thời gian chỉ là quan sát của phiên bản đã chạy, không hỗ trợ một tuyên bố năng lực production.

HDFS Compose chỉ có một NameNode/DataNode; mất node/storage có thể làm gián đoạn hoặc mất khả năng truy cập đến dữ liệu, không có HA/failover. Named volumes được cô lập theo project và `down` không xóa volumes, nhưng điều đó không thay thế backup. Readiness reader kiểm đúng marker của DB; validation cấu trúc không xác thực nguồn độc hại và không phát hiện mọi thay đổi nghiệp vụ ngoài seeder. Marker vẫn không thay transaction xuyên DB/HDFS hoặc chữ ký nguồn.

Ngoài ra, pin image/dependency và log clone không bảo đảm mọi build tương lai giống từng byte khi apt/build tooling chưa snapshot. Quyền đọc và mạng private chỉ là kiểm soát local; deployment ngoài host cần TLS, quản trị secrets và audit access phù hợp. Không nên tuyên bố an toàn tuyệt đối từ một phép quét tìm đúng các secret cục bộ đã biết.

## 8.4. Sự nhất quán giữa mục tiêu, triển khai và kết quả

RQ1: so toàn giá trị qua HDFS, giữ phim chưa chấm. RQ2: negative tests gồm lỗi HDFS. RQ3: run lặp và clone cùng host. ML/streaming/YARN ngoài phạm vi. Tính đúng, tái lập và khả năng khái quát là các tiêu chí riêng.

# 9. Conclusion & Future Work

## 9.1. Kết luận

Đồ án xây dựng luồng đọc MySQL và MongoDB trực tiếp vào Spark, kiểm schema/ràng buộc, lưu snapshot và tạo báo cáo theo phim với xử lý đúng trường hợp chưa có tương tác. Trên bản dữ liệu định danh bằng manifest, kết quả có 9.742 dòng phim và bảo toàn 100.836 lượt chấm; 18 phim chưa chấm vẫn có count 0 và avg NULL. Các kết luận này dựa trên đối chiếu giá trị và artifacts, không chỉ số lượng được mong đợi.

Các kịch bản kiểm thử đã kiểm soát nhiều dạng lỗi nguồn, chuyển kiểu và lifecycle; hai run có report tương đương và clone sạch cùng host tái tạo được kết quả. Vì phạm vi thực nghiệm hạn chế, mức hoàn thành được kết luận theo yêu cầu chức năng và điều kiện vận hành đã nêu, không mở rộng thành cam kết độ sẵn sàng, hiệu năng hoặc triển khai phân tán.

## 9.2. Hướng phát triển có thứ tự ưu tiên

Ưu tiên gần là chạy lại trên máy thành viên khác để tăng độ tin cậy của quy trình bàn giao; metadata validation đã được harden và kiểm regression trong phiên bản hiện tại. Tiếp theo, nếu cần đánh giá hiệu năng, phải thiết kế nhiều lần lặp, phân biệt cache, đo phase timings/peak resources và có baseline phù hợp; không chỉ vẽ thêm biểu đồ từ hai lần chạy hiện tại.

Nếu chuyển sang nguồn có cập nhật, cần thiết kế versioning/snapshot nhất quán hoặc ingestion gia tăng cùng cơ chế phục hồi rõ ràng. Nếu tăng quy mô, cần chuyển HDFS single-node sang cụm có HA/replication/backup phù hợp và thay phép collect toàn bộ bằng đối chiếu phân vùng hoặc chiến lược kiểm toán có chứng minh phạm vi sai số. TLS, secrets manager và kiểm soát truy cập là điều kiện triển khai production, không phải phần đã được chứng minh trong demo local.

# 10. References

[1] F. Maxwell Harper, Joseph A. Konstan. The MovieLens Datasets: History and Context. 2015. ACM Transactions on Interactive Intelligent Systems, vol. 5, no. 4, Article 19, pp. 19:1–19:19. DOI: 10.1145/2827872. https://files.grouplens.org/papers/harper-tiis2015.pdf (truy cập 2026-12-21).

[2] Michael Armbrust, Reynold S. Xin, Cheng Lian, Yin Huai, Davies Liu, Joseph K. Bradley, Xiangrui Meng, Tomer Kaftan, Michael J. Franklin, Ali Ghodsi, Matei Zaharia. Spark SQL: Relational Data Processing in Spark. 2015. Proceedings of ACM SIGMOD 2015, pp. 1383–1394. DOI: 10.1145/2723372.2742797. https://people.csail.mit.edu/matei/papers/2015/sigmod_spark_sql.pdf (truy cập 2026-12-21).

[3] GroupLens Research. MovieLens Latest Datasets. n.d.. https://grouplens.org/datasets/movielens/latest/ (truy cập 2026-12-21).

[4] Apache Software Foundation. JDBC To Other Databases — Apache Spark 3.5.10. n.d.. https://spark.apache.org/docs/3.5.10/sql-data-sources-jdbc.html (truy cập 2026-12-21).

[5] MongoDB, Inc.. Read from MongoDB in Batch Mode — Spark Connector v10.x. n.d.. https://www.mongodb.com/docs/spark-connector/v10.x/batch-mode/batch-read/ (truy cập 2026-12-21).

[6] Apache Software Foundation. NULL Semantics — Apache Spark 3.5.10. n.d.. https://spark.apache.org/docs/3.5.10/sql-ref-null-semantics.html (truy cập 2026-12-21).

[7] Apache Software Foundation. JOIN — Apache Spark 3.5.10. n.d.. https://spark.apache.org/docs/3.5.10/sql-ref-syntax-qry-select-join.html (truy cập 2026-12-21).

[8] Apache Software Foundation. Apache Parquet — Overview. n.d.. https://parquet.apache.org/docs/overview/ (truy cập 2026-12-21).

[9] Python Software Foundation. csv — CSV file reading and writing. n.d.. https://docs.python.org/3/library/csv.html (truy cập 2026-12-21).

[10] Docker, Inc.. Networking in Compose. n.d.. https://docs.docker.com/compose/how-tos/networking/ (truy cập 2026-12-21).

[11] Apache Software Foundation. CSV Files — Apache Spark 3.5.10. n.d.. https://spark.apache.org/docs/3.5.10/sql-data-sources-csv.html (truy cập 2026-12-21).

[12] GroupLens Research. MovieLens Latest Small Dataset — README. 2018. https://files.grouplens.org/datasets/movielens/ml-latest-small-README.html (truy cập 2026-12-21).
