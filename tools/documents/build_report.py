"""Build the report from real evidence; export the same DOCX with LibreOffice."""
from pathlib import Path
import json
import subprocess
from docx import Document
from docx.shared import Cm, Pt, RGBColor
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from PIL import Image, ImageDraw, ImageFont

ROOT=Path(__file__).resolve().parents[2]
OUT=ROOT/'docs/report'; OUT.mkdir(parents=True,exist_ok=True)
ASSETS=ROOT/'docs/assets'; ASSETS.mkdir(parents=True,exist_ok=True)
e=json.loads((ROOT/'docs/evidence/movielens-final-01/metrics.json').read_text())
v=json.loads((ROOT/'docs/evidence/movielens-final-01/verification.json').read_text())
source=json.loads((ROOT/'docs/evidence/movielens-final-01/source.json').read_text())
repro=json.loads((ROOT/'docs/evidence/reproducibility.json').read_text())
font='/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf'
im=Image.new('RGB',(1560,680),'#0f172a');draw=ImageDraw.Draw(im)
f=ImageFont.truetype(font,29);small=ImageFont.truetype(font,23)
def box(x,y,w,h,title,subtitle,color):
    draw.rounded_rectangle((x,y,x+w,y+h),radius=16,fill='#1e293b',outline=color,width=3)
    draw.text((x+20,y+23),title,font=f,fill=color)
    draw.text((x+20,y+68),subtitle,font=small,fill='white')
def arrow(x1,y1,x2,y2):
    draw.line((x1,y1,x2,y2),fill='#94a3b8',width=4)
    draw.polygon([(x2,y2),(x2-14,y2-8),(x2-14,y2+8)],fill='#94a3b8')
draw.text((40,25),'CSV → seed → hai DB → Spark → snapshot → report',font=f,fill='white')
box(40,140,260,120,'GroupLens CSV','Chỉ seed đọc CSV','#94a3b8')
box(400,110,300,120,'MySQL · movies','JDBC / read-only','#a78bfa')
box(400,310,300,120,'MongoDB · ratings','Mongo connector','#a78bfa')
box(810,210,300,120,'Spark local[2]','Validate + snapshot','#34d399')
box(1200,110,300,120,'raw/ · Parquet','Đọc lại độc lập','#22d3ee')
box(1200,310,300,120,'report/ · CSV','Group → LEFT JOIN','#22d3ee')
arrow(300,195,400,170);arrow(300,245,400,365);arrow(700,170,810,245);arrow(700,365,810,295)
arrow(1110,245,1200,170);arrow(1110,295,1200,365)
draw.text((40,515),'Hai marker ready cùng source ID; không có distributed transaction.',font=f,fill='#fda4af')
draw.text((40,570),'Verifier riêng: CSV ↔ DB ↔ Parquet ↔ report; không tạo expected bằng Spark.',font=small,fill='white')
im.save(ASSETS/'architecture.png')

content=f'''# BÁO CÁO ĐỒ ÁN BDA501
## Ingest data from MySQL, MongoDB to Spark
MovieLens ml-latest-small — batch ingestion và kiểm chứng dữ liệu

Nhóm 4 thành viên

| Thành viên | Họ tên | MSSV |
|---|---|---|
| 1 | [CẦN ĐIỀN] | [CẦN ĐIỀN] |
| 2 | [CẦN ĐIỀN] | [CẦN ĐIỀN] |
| 3 | [CẦN ĐIỀN] | [CẦN ĐIỀN] |
| 4 | [CẦN ĐIỀN] | [CẦN ĐIỀN] |

Giảng viên: [CẦN ĐIỀN] • Lớp/học kỳ: [CẦN ĐIỀN]

Ngày hoàn thiện nội dung: 21/12/2026
Run chuẩn: movielens-final-01 • Run lặp: movielens-final-02

Tài liệu mô tả kết quả đã thực thi, không chỉ là đề xuất. Các trường hành chính chưa được cung cấp được giữ nguyên để nhóm điền trước khi nộp. Chưa đối chiếu rubric hoặc mẫu bìa riêng của giảng viên.
---PAGE---
# 1. Lý do, mục tiêu và phạm vi
Mục tiêu của đồ án là đưa dữ liệu từ hai hệ nguồn khác mô hình vào Spark, kiểm soát schema, lưu bản chụp đầu vào và tổng hợp một báo cáo có thể kiểm toán. Câu hỏi minh họa được giới hạn: mỗi phim có bao nhiêu lượt chấm, điểm trung bình là bao nhiêu và phim nào chưa được chấm? Đồ án không xây hệ gợi ý hoặc đánh giá chất lượng phim.

MovieLens được chọn vì có danh mục phim và lượt chấm liên kết bằng movieId. GroupLens lưu ý bộ “latest” có thể thay đổi theo thời gian.[1] Vì vậy, mọi số liệu trong báo cáo gắn với checksum của bản ZIP đã tải, không coi con số quảng bá xấp xỉ trên trang tải là kết quả đo của Spark.

Hai cơ sở dữ liệu là nguồn mô phỏng do dự án seed từ CSV, không mô tả kiến trúc vận hành thật của MovieLens. MySQL lưu danh mục; MongoDB lưu các lượt chấm. Sự tách này nhằm minh họa hai connector, không phải khuyến nghị rằng mọi ứng dụng phim cần hai DB.

Phạm vi được chốt là batch toàn phần, Spark local[2] và một dòng kết quả cho mỗi phim. Không bổ sung Kafka, CDC, streaming, cluster, YARN/HDFS, cloud, dashboard, benchmark hay ML. Docker Compose đóng gói runtime để giảm khác biệt môi trường; không được xem là bằng chứng hệ thống phân tán.

Các tiêu chí nghiệm thu gồm: đọc hai DB thật; fixture và lỗi bắt buộc được kiểm; đối chiếu nội dung chứ không chỉ số đếm; MovieLens chạy lặp nhất quán; clone sạch chạy được; hồ sơ mở và render được. Giá trị học tập nằm ở đường đi dữ liệu và chuỗi bằng chứng, không ở quy mô dữ liệu.

Bố cục báo cáo: phần 2 định nghĩa dữ liệu; phần 3 mô tả kiến trúc; phần 4 trình bày triển khai; phần 5 thiết kế kiểm thử; phần 6 kết quả và giới hạn; phần 7 kết luận. Phụ lục cung cấp lệnh chạy và nguồn tham khảo.
---PAGE---
# 2. Dữ liệu và hợp đồng
Chỉ sử dụng movieId/title từ movies.csv và userId/movieId/rating từ ratings.csv. Genres, timestamp, tags và links nằm ngoài bài toán. CSV được đọc bằng parser hỗ trợ quote và Unicode, không tách chuỗi thủ công theo dấu phẩy. Title được giữ nguyên, kể cả khoảng trắng đầu/cuối; chỉ từ chối title rỗng hoặc quá 512 ký tự.

| Đối tượng | Trường | Kiểu / ràng buộc |
|---|---|---|
| MySQL movies | movie_id | INT, khóa chính, nguyên dương |
| MySQL movies | title | VARCHAR(512), NOT NULL, utf8mb4 |
| Mongo ratings | user_id, movie_id | Số nguyên dương; unique cặp khóa |
| Mongo ratings | rating | Double hữu hạn, 0.5–5.0, bước 0.5 |
| Report | rating_count | Long không âm |
| Report | avg_rating | Double hoặc NULL nếu chưa chấm |

Quan hệ toàn vẹn: mọi movie_id trong ratings phải tồn tại trong movies. Không chấp nhận trùng movie_id hoặc cặp user_id/movie_id. Danh mục rỗng bị từ chối; danh mục có phim nhưng không có ratings là trường hợp hợp lệ và vẫn tạo đủ dòng báo cáo.

Profile trên CSV đã tải cho biết {e['movies_rows']:,} phim, {e['ratings_rows']:,} ratings, {e['distinct_users']} users, {e['unrated_movies']} phim chưa chấm và 0 orphan. Dấu phẩy trong bảng số này là phân tách hàng nghìn. Các số này là quan sát từ profile; phần 6 đối chiếu riêng với snapshot/report Spark.

Manifest ghi nguồn, thời điểm tải UTC, SHA-256 của ZIP và từng file. Source ID dùng checksum ZIP; seeder đối chiếu hash từng CSV trước khi ghi. Checksum nhận diện bộ bytes, không chứng minh nguồn có chữ ký số hoặc loại bỏ yêu cầu HTTPS.

SHA-256 ZIP:
{source['archive_sha256']}

Điều kiện sử dụng đầy đủ nằm trong README kèm ZIP. Nhóm phải ghi nhận GroupLens và công trình Harper–Konstan (2015); không hàm ý tổ chức nguồn bảo trợ. Các trích dữ liệu trong hồ sơ tiếp tục chịu điều kiện nguồn, không được tự đổi sang giấy phép code.
---PAGE---
# 3. Kiến trúc và công nghệ
![Sơ đồ luồng dữ liệu](../assets/architecture.png)
Hình 1. Hai DB là nguồn nghiệp vụ của Spark; CSV không được mount vào ingest job.

MySQL và MongoDB chạy trên mạng Compose riêng, không publish cổng DB ra host. Seed-job có quyền ghi; spark-job chỉ có tài khoản đọc. File .env được tạo ngẫu nhiên, mode 0600 và Git ignored. Entry point tạo ánh xạ UID/GID host rồi hạ quyền trước khi chạy Python/Spark để output có thể được mở hoặc xóa trên host.

Spark SQL JDBC đọc dữ liệu quan hệ thành DataFrame và cần driver DB trên classpath.[2] Dự án đặt Connector/J trong /opt/jars và khai báo driver rõ ràng. MongoDB Spark Connector batch dùng format mongodb, cấu hình database/collection và có thể nhận schema thay vì suy luận mẫu.[3] ID được đọc không mất thông tin, kiểm BSON int/long và miền INT trước cast; không để converter cắt phần thập phân. Dự án chọn schema tường minh để kiểm soát các cột dùng cho phép nối.

| Thành phần | Runtime đã quan sát |
|---|---|
| Python / Java | 3.12.16 / 17.0.21.1 |
| Spark / Scala | 3.5.10 / 2.12.18 |
| MySQL / MongoDB | 8.4.13 / 8.0.40 |
| MySQL Connector/J | 9.7.0 |
| Mongo Spark Connector | 10.7.0, artifact _2.12 |

Bản pin/digest chi tiết nằm trong docs/evidence/runtime/software-versions.json. Java 17 thay đề xuất Java 11 ban đầu vì runtime đã được kiểm với cả hai connector; nếu rubric bắt buộc Java 11 cần đổi runtime và kiểm lại, không tuyên bố đã đáp ứng yêu cầu chưa nhận được.
---PAGE---
# 4. Quy trình triển khai
Bước 1 — Tải và profile. Downloader dùng HTTPS có xác minh TLS, kiểm ZIP entries, giới hạn kích thước và profile trước khi công bố file. Đã có artifact thì từ chối ghi đè. Live manifest sinh khi tải, không commit; provenance của run chuẩn được giữ trong evidence để clone mới vẫn tải được.

Bước 2 — Seed kiểm soát. Kiểm cả hai CSV trước kết nối DB. Khi một trong các bảng/collection mục tiêu có dữ liệu thì từ chối, không truncate/drop. MySQL chèn theo batch trong transaction; MongoDB chèn ordered batches. Seeder đọc lại mọi giá trị để đối chiếu và chỉ tạo shared readiness hợp lệ sau khi cả hai nguồn đã được kiểm.

Một marker metadata ở mỗi DB mang dataset/source ID/counts/status giống nhau. Marker không phải nguồn nghiệp vụ thứ ba. Không có distributed transaction: lỗi Mongo có thể để lại prefix và pending marker; MySQL rollback riêng. Hướng phục hồi an toàn là giữ bằng chứng và dùng namespace mới, không tự xóa dữ liệu không rõ nguồn.

Bước 3 — Ingest. Run ID phải đúng grammar và chưa được sử dụng. Sau khi giữ chỗ thư mục, state là running. Job đọc cả hai marker bằng read accounts, đọc MySQL bằng JDBC và Mongo bằng connector, kiểm schema/null/duplicate/orphan/range/count. Các DataFrame nguồn được persist trong run để hạn chế đọc lại nguồn thay đổi.

Bước 4 — Snapshot. Ghi raw/movies và raw/ratings bằng Parquet rồi đọc lại. Các bước tổng hợp chỉ dùng snapshot đó. Marker trước/sau phải khớp; demo phải giữ DB bất biến. Đây không phải snapshot transaction xuyên nguồn; sửa đồng thời không đổi marker không nằm trong cam kết nhất quán.

Bước 5 — Tổng hợp và kiểm toán. Group ratings theo movie_id tạo count và avg trước khi LEFT JOIN danh mục. Count thiếu được thay bằng 0, avg giữ NULL. Report được ghi UTF-8 CSV, header, quote đúng và không trim title. Python độc lập cộng điểm và chia số lượt từ snapshot để so lại từng dòng CSV trước khi tạo metrics success.

Bước 6 — Verifier riêng. Một tiến trình được cấp CSV để đối chiếu toàn CSV–DB–Parquet và report. Khi thất bại, job exit khác 0, state failed và log đã lược chi tiết credentials. Run ID cũ luôn bị từ chối để không thay evidence bằng kết quả mới.
---PAGE---
# 5. Thiết kế kiểm thử và bằng chứng lỗi
Fixture tối thiểu được thiết kế để một phép INNER JOIN sai hoặc thay NULL bằng 0 đều bị phát hiện. Có title Unicode/dấu phẩy để phát hiện parser sai; regression bổ sung có quote và whitespace để kiểm đường ghi CSV.

| movie_id | rating_count | avg_rating |
|---|---|---|
| 1 | 2 | 4.5 |
| 2 | 1 | 2.5 |
| 3 | 0 | NULL |

Các lớp kiểm thử: unit cho profile/download/config/contracts/transforms/verifier; integration cho seed, metadata và toàn giá trị snapshot; E2E cho pipeline success, credential sai, source pending và run ID cũ. Bên cạnh pytest, acceptance script trên host dừng thật từng DB và kiểm CLI không ghi metrics success mới, rồi bật lại DB.

| Quan sát | Kết quả sau sửa CSV |
|---|---|
| Unit | 63 passed |
| Integration | 5 passed, 1 skipped opt-in |
| E2E | 4 passed |
| MySQL dừng / MongoDB dừng | Đều exit 2, không success metrics mới |
| Partial-seed opt-in ở namespace riêng | 1 passed; pending bị từ chối |
| Quét log theo secret trong .env | Passed, không in giá trị secret |

Skip không được tính là pass: test partial seed chỉ chạy khi chủ động dùng namespace mới và RUN_PARTIAL_SEED_TEST=1. Nó tạo unique index nghiêm hơn để ordered insert Mongo thất bại sau hai dòng; quan sát hai dòng Mongo/pending, zero committed MySQL và readiness bị từ chối.

Verifier còn được kiểm bằng báo cáo cố ý sửa avg hoặc title nhưng giữ nguyên counts. Các test phải phát hiện nội dung sai; vì vậy “đủ số dòng” không được dùng thay kiểm toán. Fixture được chạy trên namespace mới của acceptance, không dùng volume MovieLens để tạo giả bằng chứng pass.

Quá trình chạy thật phát hiện hai lỗi mà fixture cũ chưa bao phủ: quote trong phim 7789 và trailing whitespace trong phim 27008. Mỗi lỗi có regression RED→GREEN trước khi chạy MovieLens lại; các run lỗi không được chọn làm chuẩn. Review độc lập cuối phát hiện thêm ID Mongo bị cắt, marker success khi run lỗi và record CSV rỗng bị bỏ qua; bảy regression được quan sát fail trước sửa rồi pass. Success marker nay công bố sau shutdown và được thu hồi nếu terminal write lỗi.
---PAGE---
# 6. Kết quả, đối chiếu và giới hạn
Run chuẩn movielens-final-01 đã đọc trực tiếp hai DB. Code xử lý dữ liệu ở commit 2297131; các commit hồ sơ về sau không đổi kết quả đã đo. Run movielens-final-02 chạy lặp trên cùng nguồn, so theo khóa và avg abs_tol=1e-9, không so bytes Parquet/CSV hoặc thời gian.

| Đại lượng | CSV/profile | Spark snapshot/report |
|---|---|---|
| Phim | {e['movies_rows']:,} | {e['report_rows']:,} report rows |
| Ratings | {e['ratings_rows']:,} | {e['total_rating_count']:,} tổng rating_count |
| Users phân biệt | {e['distinct_users']} | {e['distinct_users']} |
| Phim chưa chấm | {e['unrated_movies']} | {e['unrated_movies']} |
| So nội dung | Nguồn CSV | Toàn CSV–DB–Parquet/report passed |

Các bất biến đều đạt: mỗi movie_id đúng một dòng; số report bằng danh mục; tổng rating_count bằng số ratings. Kết quả không diễn giải phim nhiều ratings là hay hơn, không suy ra điểm trung bình đại diện cho toàn bộ dân số và không làm benchmark tốc độ.

| Ví dụ từ verifier | Số lượt | Điểm TB hiển thị |
|---|---|---|
| Toy Story (1995), id 1 | 215 | 3.9209302326 |
| Jumanji (1995), id 2 | 110 | 3.4318181818 |
| Innocents, The (1961), id 1076 | 0 | NULL |

Bảng ví dụ làm tròn chỉ để đọc; file kết quả lưu double đầy đủ. Evidence chứa mẫu cố định 10 phim gồm một phim chưa chấm, nhưng phép so thực tế kiểm đủ {v['checked_movies']:,} phim và mọi rating. Trích dữ liệu chịu cùng điều kiện GroupLens.

Clone sạch commit {repro['code_commit'][:7]} trên cùng Linux host, namespace {repro['namespace']}, tải dataset lại, dùng secrets/volumes/output mới và chạy đúng README thành công. Report repro-01 bằng run chuẩn theo giá trị; host ghi/xóa file output được. Docker layer cache được dùng lại, không gọi là build không cache.

Giới hạn: local[2], full batch, verifier collect về driver cho bộ nhỏ; không chứng minh scale-out, hiệu năng hoặc transaction xuyên DB. Chưa kiểm máy nhóm khác/Windows/macOS. Gói apt/build tooling chưa snapshot nên không đảm bảo build giống từng byte trong tương lai. Rubric và thông tin thành viên còn chờ nhóm cung cấp.
---PAGE---
# 7. Kết luận và hướng phát triển
Đồ án hoàn thành đường đi từ dữ liệu nguồn qua MySQL/MongoDB đến Spark, snapshot và báo cáo có kiểm toán. Quan trọng hơn các con số, mỗi kết luận được nối với artifact: manifest cho bytes nguồn, markers cho readiness, snapshots cho đầu vào run, audit/metrics cho kết quả và verification cho so nội dung độc lập.

Kết quả chuẩn là {e['report_rows']:,} dòng phim, {e['total_rating_count']:,} ratings được bảo toàn và {e['unrated_movies']} phim chưa chấm vẫn xuất hiện với avg NULL. Hai run cùng nguồn bằng nhau về dữ liệu. Clone sạch cùng host đã tái lập kết quả mà không dùng volumes/output cũ.

Thiết kế đơn giản có chủ đích: không thêm streaming, phân tán hay ML chỉ để tăng danh sách công nghệ. Phần có thể mở rộng sau học phần là kiểm thử trên máy thành viên khác, quản trị secret tập trung, TLS DB cho triển khai ngoài máy cục bộ, kiểm schema drift và cơ chế snapshot nhất quán hơn khi nguồn có ghi đồng thời. Đây là hướng tiếp theo, không phải chức năng đã triển khai.

Trước khi nộp, nhóm điền bốn họ tên/MSSV, giảng viên/lớp/học kỳ và đối chiếu rubric. Phân vai trình bày đề xuất: thành viên 1 mục tiêu/dữ liệu; thành viên 2 kiến trúc/connectors; thành viên 3 validation/test; thành viên 4 kết quả/demo. Đây chỉ là đề xuất, không khẳng định ai đã thực hiện công việc nào.

Hồ sơ đi kèm: README chạy lại được; BaoCao.docx/PDF; slide 10 trang có speaker notes; demo/Q&A; evidence và release checklist. Remote GitHub chưa tạo/push vì cần người dùng duyệt tên và visibility. Nhánh local được giữ để người dùng review trước khi merge.

Minor được hoãn: hardening cardinality/grammar metadata khi DB bị sửa thủ công; seeder tạo marker đúng và pipeline/verifier vẫn kiểm counts/source ID. Không coi marker là chữ ký xác thực nguồn độc hại.

Kết luận không vượt evidence: không tuyên bố hệ thống production, không coi Docker là cluster và không suy luận ưu thế hiệu năng Spark từ thử nghiệm nhỏ.
---PAGE---
# Phụ lục A — Chạy và kiểm tra
Cài môi trường theo README. Để chạy lại trên nguồn MovieLens đã seed của project chính, dùng run ID mới, không seed lại hoặc ghi đè run chuẩn.

```bash
./project.sh up
./project.sh run --dataset movielens --run-id demo-moi
./project.sh verify --run-id demo-moi
./project.sh down
```

Kiểm trước demo: Docker hoạt động, hai DB healthy, source ready đúng manifest, output ID chưa tồn tại. Cho xem counts/schema ở hai nguồn; chạy job; mở metrics, report và phim id 1076 có count 0/avg NULL. Nếu live lỗi, trình bày evidence movielens-final-01 và nói rõ đó là kết quả đã lưu, không gọi là run live vừa thành công.

Để seed fixture và chạy tests, dùng Compose project mới; không trỏ tests vào MovieLens vì tests có sửa rồi khôi phục markers. Run ID lỗi vẫn được giữ; thay ID, không xóa evidence chỉ để chạy lại. Quy trình clone sạch và cách phục hồi seed dở dang nằm trong docs/reproducibility.md và docs/seed-recovery.md.

# Phụ lục B — Nguồn và điều kiện sử dụng
[1] GroupLens. MovieLens Latest Datasets. Trang chính thức và README trong ZIP tải qua HTTPS. Không coi dataset latest là bản bất biến; checksum ở phần 2 xác định bản sử dụng.
[2] Apache Spark 3.5.10. JDBC To Other Databases. Dùng cho DataFrameReader JDBC và yêu cầu driver classpath.
[3] MongoDB Spark Connector v10.x. Read from MongoDB in Batch Mode. Dùng cho format mongodb, database/collection và explicit schema.

Trích dẫn học thuật dữ liệu: F. Maxwell Harper, Joseph A. Konstan (2015), The MovieLens Datasets: History and Context, ACM Transactions on Interactive Intelligent Systems 5(4), Article 19. DOI 10.1145/2827872.

Điều kiện đầy đủ: data/manifests/upstream-README.txt sau download; excerpt gốc ở docs/evidence/movielens-final-01/source.json. Dùng nghiên cứu, ghi nhận tác giả, không hàm ý bảo trợ; phân phối bản biến đổi phải giữ điều kiện, dùng thương mại phải xin phép theo README. Đây là tóm tắt vận hành, không thay văn bản nguồn.

Bằng chứng nội bộ: docs/evidence/movielens-final-01/metrics.json, verification.json, source.json; docs/evidence/accepted-run.json; docs/evidence/fixture/test-summary.json; docs/evidence/reproducibility.json. Các số liệu kết quả trong báo cáo lấy trực tiếp từ bộ evidence này.
'''
refs=(ROOT/'docs/sources/references.txt').read_text(encoding='utf-8')
content += '\n'+refs+'\n'
(OUT/'BaoCao.md').write_text(content,encoding='utf-8')
doc=Document(); sec=doc.sections[0];sec.page_height=Cm(29.7);sec.page_width=Cm(21)
sec.top_margin=sec.bottom_margin=Cm(1.8); sec.left_margin=sec.right_margin=Cm(2)
normal=doc.styles['Normal'];normal.font.name='DejaVu Sans';normal.font.size=Pt(10)
normal.paragraph_format.space_after=Pt(7)
for name in ['Heading 1','Heading 2']:
    doc.styles[name].font.name='DejaVu Sans';doc.styles[name].font.color.rgb=RGBColor.from_string('173B60')
    doc.styles[name].font.size=Pt(18 if name=='Heading 1' else 14)
header=sec.header.paragraphs[0];header.text='BDA501  |  MOVIELENS SPARK INGESTION';header.style='Caption'
foot=sec.footer.paragraphs[0];foot.alignment=2
foot.add_run('Run chuẩn: movielens-final-01  •  Trang ')
fld=OxmlElement('w:fldSimple');fld.set(qn('w:instr'),'PAGE');foot._p.append(fld)
lines=content.splitlines();i=0;incode=False
while i<len(lines):
    line=lines[i]
    if line=='---PAGE---': doc.add_page_break()
    elif line.startswith('```'): incode=not incode
    elif line.startswith('!['): doc.add_picture(str(ASSETS/'architecture.png'),width=Cm(17))
    elif line.startswith('|'):
        rows=[]
        while i<len(lines) and lines[i].startswith('|'):
            cells=[x.strip() for x in lines[i].strip('|').split('|')]
            if not all(set(x)<=set('-: ') for x in cells): rows.append(cells)
            i+=1
        table=doc.add_table(rows=0,cols=len(rows[0]));table.style='Table Grid'
        for rn,row in enumerate(rows):
            cells=table.add_row().cells
            for c,text in zip(cells,row):
                c.text=text
                for p in c.paragraphs:
                    p.paragraph_format.space_after=Pt(4)
                    for r in p.runs:r.font.size=Pt(9);r.bold=rn==0
            if rn==0:
                repeat=OxmlElement('w:tblHeader');table.rows[0]._tr.get_or_add_trPr().append(repeat)
        continue
    elif line.startswith('## '):doc.add_heading(line[3:],level=2)
    elif line.startswith('# '):doc.add_heading(line[2:],level=1)
    elif line.strip():
        p=doc.add_paragraph(line)
        if incode:
            for r in p.runs:r.font.name='DejaVu Sans Mono';r.font.size=Pt(9)
    i+=1
doc.save(OUT/'BaoCao.docx')
print('Created DOCX/Markdown/architecture from accepted evidence')
subprocess.run(['libreoffice','-env:UserInstallation=file://'+str(ROOT/'.superpowers/lo-report'),'--headless','--convert-to','pdf','--outdir',str(OUT),str(OUT/'BaoCao.docx')],check=True)
