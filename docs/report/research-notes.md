# Ghi chú nghiên cứu cho báo cáo BDA501 — MovieLens batch ingestion

Ngày truy cập: 21/12/2026. Đây là tài liệu tổng hợp học thuật, **không phải bản bàn giao vận hành**, không thay thế mười chương của báo cáo chính. Ký hiệu `[n]` tham chiếu ledger riêng `academic-ledger.json`; khóa ổn định và thông tin thư mục nằm trong `academic-references.json`. `year: null` nghĩa là không xác minh năm xuất bản của trang tài liệu, không phải năm 2026. Các diễn giải thiết kế dưới đây là đề xuất phân tích, không phải xác nhận repo đã triển khai.

## 1. Công trình liên quan: từ nguồn gốc dữ liệu đến cơ chế tích hợp

Harper và Konstan xem MovieLens là sản phẩm của một nền tảng tương tác thay đổi theo thời gian, không phải ma trận đánh giá trung lập, bất biến. Phần 3 phân biệt các bộ lưu trữ với `latest`/`latest-small` cập nhật định kỳ. Bài báo tạo cơ sở cho việc mô tả nguồn gốc và giới hạn dữ liệu trước khi phân tích.[1]

Armbrust và cộng sự giải quyết một vấn đề bổ sung: kết hợp truy vấn quan hệ với mã thủ tục trên dữ liệu dị thể. Đóng góp liên quan trực tiếp là DataFrame có schema, Catalyst và giao diện nguồn ngoài; không phải một thuật toán khuyến nghị mới.[2]

**Tổng hợp để dùng trong chương tổng quan:** hai công trình đặt ra hai yêu cầu khác nhau: hiểu dữ liệu được hình thành thế nào và biểu diễn thống nhất để xử lý thế nào. Đề tài có thể được định vị là vận dụng các nguyên lý này cho quy trình batch có kiểm định, không tự nhận phát minh cơ chế tích hợp hay cải thiện chất lượng khuyến nghị.[1][2]

**Thư mục đã đối chiếu:** bản PDF Harper/Konstan của tác giả có DOI giữ chỗ và 20 trang; trích dẫn chính thức trong README là TiiS 5(4), Article 19, 19:1–19:19, DOI `10.1145/2827872`.[12] DOI Spark SQL xuất hiện trong PDF; Crossref xác nhận năm 2015 và trang 1383–1394.[2][14] Không chép `0000001.0000001` vào danh mục.

## 2. Ingestion dị thể, ETL/ELT và lựa chọn đường đọc

JDBC cung cấp đường đọc bảng quan hệ vào Spark; tài liệu phân biệt phân vùng đọc, số kết nối đồng thời và predicate pushdown. `lowerBound`/`upperBound` dùng xác định bước phân vùng, **không lọc** hàng ngoài khoảng.[4] MongoDB Connector 10.x đọc collection theo batch bằng `format("mongodb")`; nếu không truyền schema, việc suy luận dựa trên lấy mẫu.[5]

**Khung diễn giải đề xuất:** gọi ETL khi phần biến đổi mục tiêu nằm trước bước nạp đầu ra; gọi ELT khi dữ liệu được nạp vào tầng đích rồi mới biến đổi ở đó. Phải chỉ rõ ranh giới đang xét, vì lưu vào MySQL/MongoDB để minh họa nguồn dị thể rồi đọc lại bằng Spark không tự động biến toàn bộ quy trình thành ELT. Đây là quy ước phân tích cho báo cáo; không gán định nghĩa này cho hai bài báo.

| Đường đọc | Điều cần phân biệt trong lập luận | Giới hạn bằng chứng |
|---|---|---|
| CSV | Tệp trao đổi có parser, header, quoting và hợp đồng kiểu riêng; Python `csv.reader` mặc định trả chuỗi.[9] | Đọc tệp không chứng minh dữ liệu đã qua DB. |
| Python driver → đối tượng Python → DataFrame | **Suy luận kiến trúc:** quyền điều khiển truy vấn, phân trang và chuyển kiểu thuộc mã ứng dụng. Nếu gom toàn bộ kết quả vào danh sách trên driver thì chính danh sách đó là điểm tập trung. | Chỉ kết luận có điểm tập trung sau khi audit xác nhận cách đọc; không quy mọi Python driver là không streaming. |
| Spark JDBC/Mongo connector | Nguồn ngoài gắn với API đọc DataFrame; JDBC có tham số phân vùng, Mongo có cấu hình nguồn và suy luận schema.[4][5] | Có khả năng không đồng nghĩa repo đã bật; chưa xác nhận song song hóa, pushdown hoặc lợi ích tốc độ. |

Không xếp hạng nhanh/chậm khi chưa có thực nghiệm cùng dữ liệu, phần cứng, cache và cấu hình. Bảng trên so sánh trách nhiệm và ranh giới xử lý, không phải benchmark.

## 3. DataFrame, mức hạt tổng hợp và LEFT JOIN/NULL

DataFrame là tập hàng phân tán có cùng schema; biểu thức quan hệ được ghi nhận thành kế hoạch và thực thi lười, cho phép tối ưu hóa. Các phép `select`, `join`, `groupBy` là cơ sở diễn đạt biến đổi có cấu trúc.[2]

LEFT JOIN giữ hàng phía trái và điền NULL ở phía phải nếu không khớp.[7] `COUNT(*)` đếm hàng kể cả NULL; `COUNT(cột)` bỏ NULL. `AVG` bỏ NULL và trả NULL khi đầu vào rỗng/toàn NULL; `WHERE` chỉ giữ điều kiện TRUE.[6]

**Hệ quả cho MovieLens, cần đối chiếu audit:**
- Chọn `movies` làm tập nền khi mục tiêu là hồ sơ mọi phim; không thay INNER JOIN chỉ vì bảng kết quả trông gọn hơn. Điều kiện bảo toàn số phim còn phụ thuộc khóa phía phải có duy nhất hay không.[7]
- Tổng hợp rating và tag riêng về mức một hàng cho mỗi `movieId` trước khi nối. **Suy luận quan hệ:** nối hai bảng sự kiện một-nhiều trực tiếp có thể nhân bản cặp rating–tag; LEFT JOIN tự nó không ngăn điều này.[7]
- Với phim chưa có rating, số lượt có thể biểu diễn bằng 0 nếu đó là quy ước đã nêu, nhưng trung bình nên còn NULL: không có quan sát khác với quan sát có giá trị 0. Đếm cột khóa sự kiện thay vì `COUNT(*)` trên hàng sinh bởi LEFT JOIN.[6][7]
- Bộ lọc `WHERE` trên cột phía phải có thể loại hàng không khớp vì so sánh với NULL không trả TRUE. Việc lọc trước nối, trong `ON`, hay sau nối phải theo câu hỏi phân tích.[6]

## 4. Kiểm định schema trước chuyển kiểu

README quy định bốn tệp `movies`, `ratings`, `tags`, `links`, encoding UTF-8, trường có dấu phẩy được bao dấu nháy; rating theo bước nửa sao và timestamp theo giây từ epoch UTC.[12] Vì vậy, kiểm định không nên chỉ là “ép số thành công”.

`DictReader` dùng header làm khóa; trường thừa/thiếu được xử lý qua `restkey`/`restval`, không mặc nhiên là lỗi nghiệp vụ. `csv.reader` không tự chuyển kiểu số, trừ tùy chọn `QUOTE_NONNUMERIC`.[9] Spark CSV cũng có bẫy riêng: `enforceSchema=true` có thể bỏ qua header; suy luận schema cần thêm lượt đọc; hàng nhiều/ít token hơn schema không được coi là corrupt record. Vì thế `FAILFAST` không thay thế kiểm tra cấu trúc CSV.[11]

**Thiết kế kiểm định đề xuất, chưa khẳng định đã có trong repo:** kiểm tra header và số trường; giữ giá trị thô; kiểm tra rỗng và khả năng parse; kiểm tra miền giá trị/khóa; sau đó mới chuyển kiểu và đối chiếu số hàng đầu vào–chấp nhận–loại. Khóa ngoài, trùng khóa và chính sách cách ly lỗi cần được công bố riêng. Không gọi schema inference là data validation: Mongo lấy mẫu có thể không biểu diễn mọi trường hợp trong collection.[5]

Đối với `links.csv`, phân biệt mã định danh từ nguồn ngoài với đại lượng đo; không suy ra cần chuyển mọi cột có chữ số thành số. **Khuyến nghị thiết kế:** bảo toàn biểu diễn gốc khi cần tái xuất hoặc ghép URL; kiểu đích cụ thể phải theo hợp đồng dự án, không tự đổi trong phần viết báo cáo.

## 5. Snapshot, provenance và tính tái lập

Trang `latest` cảnh báo dữ liệu thay đổi và không lưu phiên bản cũ, dù giữ liên kết tải ổn định.[3] Danh mục GroupLens xếp latest vào giáo dục/phát triển, tách khỏi nhóm benchmark nghiên cứu.[13] Vì vậy, phù hợp nhất ở đây là nghiên cứu tình huống kỹ thuật trên một bản dữ liệu xác định, không trình bày latest như benchmark lưu trữ bất biến.

**Đề xuất provenance cho báo cáo:** ghi URL tải, ngày lấy, định danh snapshot, số bản ghi đo trên batch, schema, phiên bản môi trường và quy tắc xử lý. Checksum chỉ có ý nghĩa khi được tính từ tệp thật; nghiên cứu nguồn lần này không tính checksum dataset và không thay số đo batch bằng số trên website. “Snapshot” ở đây là bản chụp logic do dự án định danh, không tự suy ra snapshot isolation của nhiều DB.

Parquet là định dạng tệp dạng cột, có cơ chế mã hóa và nén; có thể được giải thích như đầu ra phân tích có cấu trúc.[8] Không suy ra ACID, versioning, tỷ lệ nén hay tốc độ thực tế chỉ từ lựa chọn định dạng.[8]

Tên dịch vụ và cổng container trong Compose phục vụ giao tiếp nội bộ; cổng công bố phục vụ truy cập từ host/bên ngoài mạng.[10] Nêu endpoint và phiên bản như điều kiện tái lập, nhưng tránh biến chương phương pháp thành danh sách thao tác triển khai. Tài liệu mạng không chứng minh hệ thống đang chạy hoặc cấu hình hiện tại đúng.

Timestamp trong MovieLens ghi thời điểm đánh giá, không phải thời điểm xem phim; do đó không diễn giải tổng hợp theo timestamp thành lịch sử tiêu thụ phim.[1]

## 6. Phạm vi đã đọc và điều chưa xác minh

- Đã tải HTTPS có xác minh chứng thư và đọc toàn bộ văn bản trích xuất của hai PDF gốc: Harper/Konstan 20 trang, Spark SQL 12 trang. Không coi snippet tìm kiếm là đã đọc bài. `pypdf` cảnh báo thiếu fontTools khi giải mã một số font; phần văn xuôi dùng ở đây đọc được. Chưa kiểm tra hình/biểu đồ trực quan, nên không rút số đo từ hình.
- Đã đọc các phần tài liệu chính thức trực tiếp phục vụ lập luận; Spark dùng URL cố định 3.5.10, Mongo dùng nhánh 10.x. Tài liệu Python, Docker và Parquet là trang động; không xác nhận chúng khớp phiên bản runtime của repo.
- Trang ACM cho Harper/Konstan trả HTTP 403. Đã xác minh DOI/thông tin xuất bản qua README của chính GroupLens.[12] Một đường blog thử nghiệm trả 404 và một host LensKit không phân giải DNS; không dùng chúng làm tài liệu tham khảo. Không tuyên bố đã đọc bản version-of-record.
- Spark SQL phần đánh giá dùng môi trường và workload của các tác giả, không phải batch MovieLens của đề tài. **Không dùng hệ số tăng tốc của bài báo làm kết quả dự án.**[2]
- Chưa tải ZIP trong nhiệm vụ nghiên cứu này. Số liệu trong README là công bố của nhà phát hành, không phải kết quả kiểm đếm bản cục bộ.[12] Chưa xác minh schema, số hàng, chất lượng dữ liệu, khóa, checksum, thời gian chạy, kế hoạch Spark, cấu hình connector hoặc quyền DB của repo; audit độc lập phải cung cấp bằng chứng đó.
- Không khảo sát sâu recommender/ML, streaming, quản trị role MySQL/MongoDB hay định lý phân tán: chúng không cần để giải thích batch ingestion hiện tại. Không sửa sản phẩm, builder, DB, ledger cũ hoặc tạo commit.

## 7. Cách đưa vào báo cáo mười chương

Dùng mục 1 để viết lập luận công trình liên quan; mục 2–4 để giải thích lựa chọn phương pháp; mục 5 để đặt yêu cầu tái lập; mục 6 để giới hạn kết luận. Đây là gợi ý bố trí, không thay tên hoặc thứ tự mười chương người dùng yêu cầu. Mỗi khẳng định về **đã triển khai/đã đo** phải dựa vào audit và đầu ra thật; nguồn ngoài chỉ hỗ trợ nguyên lý, ngữ nghĩa và nguồn gốc dữ liệu. Không trộn citation số của ledger cũ với ledger học thuật mới.

## Sources

[1] https://files.grouplens.org/papers/harper-tiis2015.pdf — The MovieLens Datasets: History and Context
[2] https://people.csail.mit.edu/matei/papers/2015/sigmod_spark_sql.pdf — Spark SQL: Relational Data Processing in Spark
[3] https://grouplens.org/datasets/movielens/latest — MovieLens Latest Datasets
[4] https://spark.apache.org/docs/3.5.10/sql-data-sources-jdbc.html — JDBC To Other Databases — Spark 3.5.10
[5] https://www.mongodb.com/docs/spark-connector/v10.x/batch-mode/batch-read — Read Data from MongoDB — Spark Connector 10.x
[6] https://spark.apache.org/docs/3.5.10/sql-ref-null-semantics.html — NULL Semantics — Spark 3.5.10
[7] https://spark.apache.org/docs/3.5.10/sql-ref-syntax-qry-select-join.html — JOIN — Spark 3.5.10
[8] https://parquet.apache.org/docs/overview — Apache Parquet Overview
[9] https://docs.python.org/3/library/csv.html — csv — CSV File Reading and Writing
[10] https://docs.docker.com/compose/how-tos/networking — Networking in Compose
[11] https://spark.apache.org/docs/3.5.10/sql-data-sources-csv.html — CSV Files — Spark 3.5.10
[12] https://files.grouplens.org/datasets/movielens/ml-latest-small-README.html — MovieLens Latest Small Dataset README
[13] https://grouplens.org/datasets/movielens — MovieLens — GroupLens dataset catalogue
[14] https://api.crossref.org/works/10.1145/2723372.2742797 — Crossref bibliographic record: Spark SQL
