# BDA501 — Ingest MySQL & MongoDB to Spark

MovieLens `ml-latest-small`: danh mục phim ở **MySQL**, lượt chấm ở **MongoDB**. Spark đọc trực tiếp hai DB, kiểm hợp đồng, ghi snapshot Parquet rồi tạo một dòng báo cáo cho mỗi phim. Chạy batch `local[2]`, không có Kafka, ML, cloud hay Hadoop/YARN.

## Hồ sơ đồ án

**Giảng viên hướng dẫn: PGS.TS. Phan Duy Hùng.** Thông tin nhóm ở `docs/team.json` và bìa hồ sơ.

| Tài liệu | Bản xem | Bản chỉnh sửa |
|---|---|---|
| Báo cáo học thuật — 10 chương | [PDF](docs/report/BaoCao.pdf) | [Word](docs/report/BaoCao.docx) |
| Slide Material light | [PDF](docs/slides/ThuyetTrinh.pdf) | [PowerPoint](docs/slides/ThuyetTrinh.pptx) |

Repository chỉ chứa mã nguồn, tests, hồ sơ/builder và evidence nhỏ để kiểm chứng. `.env`, CSV/ZIP gốc, DB volumes, output hàng loạt, venv và cache/render cục bộ được loại khỏi Git. Giữ lịch sử commit để truy về đúng runtime revision của các run, không đổi code identity trong evidence. Xem `docs/publication.md` về phạm vi công khai.

## Kết quả đã kiểm chứng

Run chuẩn **`academic-03`**, chạy lặp `academic-04`: **9.742 phim / 100.836 ratings / 610 users / 18 phim chưa chấm**. Đã so toàn bộ giá trị CSV–DB–Parquet và toàn bộ report bằng Python độc lập; hai run bằng nhau theo khóa với sai số avg `1e-9`. Xem `docs/evidence/accepted-run.json` và `docs/evidence/academic-03/`.

## Yêu cầu

Linux x86_64, Bash, Python 3 chuẩn và Docker Engine + Docker Compose v2; tài khoản có quyền dùng Docker. Không cần Java/Spark/MySQL/Mongo trên host. Internet cần cho build lần đầu và tải dữ liệu; connectors nằm sẵn trong image sau build, không tải JAR lúc ingest. Dành đủ RAM cho hai DB và Spark; không tuyên bố đây là benchmark hoặc cluster phân tán.

Đã kiểm trên cùng host Linux. Chưa kiểm Windows/macOS hoặc máy của thành viên khác. Runtime ghi tại `docs/evidence/academic-03/software-versions.json`: Spark 3.5.10, Scala 2.12.18, Java 17, Python 3.12; MySQL 8.4, MongoDB 8.0. Image nền/DB pin theo digest, thư viện Python và connectors pin phiên bản. Gói apt và build tooling chưa có snapshot mirror nên không hứa build tương lai giống từng byte.

## Chạy mới từ đầu

Thực hiện trong thư mục repository. Dùng một Compose namespace mới, không tái sử dụng namespace có dữ liệu không rõ nguồn gốc.

```bash
./project.sh init
./project.sh --project bda501-repro build
./project.sh --project bda501-repro up
./project.sh --project bda501-repro download
./project.sh --project bda501-repro profile
./project.sh --project bda501-repro seed --dataset movielens
./project.sh --project bda501-repro run --dataset movielens --run-id repro-01
./project.sh --project bda501-repro verify --run-id repro-01
./project.sh --project bda501-repro down
```

`init` tạo `.env` ngẫu nhiên mode 0600; không in secret và từ chối ghi đè. `download` tải HTTPS từ GroupLens, từ chối ghi đè raw files, giữ manifest SHA-256 và README/license nguồn. Nếu đã có dữ liệu thì bỏ qua init/download sau khi kiểm tra đúng manifest. Không copy `.env` lên Git hoặc gửi qua chat.

Trên máy dự án hiện tại, nguồn MovieLens đã seed: **không seed lại**. Dùng `./project.sh up`, `./project.sh run --dataset movielens --run-id demo-live-01` (ID mới), rồi `./project.sh verify --run-id demo-live-01`.

## Output

```text
outputs/<run-id>/
  state.json                 # running → success hoặc failed
  failure.json               # chỉ khi có lỗi, không chứa chi tiết credentials
  raw/movies/                # Parquet snapshot đọc MySQL
  raw/ratings/               # Parquet snapshot đọc MongoDB
  report/movies/part-*.csv    # CSV UTF-8, header, quote RFC-style
  report/schema.json
  audit.json                 # tính độc lập từ snapshot
  metrics.json               # success chỉ sau đọc lại/đối chiếu report
  verification.json          # verifier riêng đối chiếu CSV–DB–Parquet–report
```

Report: `movie_id,title,rating_count,avg_rating`. Group ratings trước rồi LEFT JOIN danh mục. Phim chưa chấm có `rating_count=0`, `avg_rating=NULL` (CSV trường trống), không thay bằng 0. Không làm tròn giá trị lưu; chỉ làm tròn khi trình bày. Mọi title, dấu phẩy, quote, Unicode và khoảng trắng được giữ nguyên.

## Test và smoke

Fixture phải dùng namespace riêng, không chạy integration/E2E vào MovieLens vì tests cố ý sửa rồi khôi phục metadata.

```bash
./project.sh --project bda501-fixture-new up
./project.sh --project bda501-fixture-new seed --dataset fixture
./project.sh --project bda501-fixture-new test --suite all
./project.sh --project bda501-fixture-new down
```

`all` lần lượt chạy unit (Spark job chỉ có read credentials), integration và E2E (test runner có seed credentials). Fixture có 3 phim/3 ratings; kết quả `(1,2,4.5),(2,1,2.5),(3,0,NULL)`. Test dở dang cố ý cần namespace trống và biến opt-in; xem `docs/seed-recovery.md`.

Để kiểm toàn luồng trên namespace mới, gồm dừng từng DB và quét secret, chạy trên host:

```bash
python3 scripts/acceptance.py
```

Script tạo namespace tên duy nhất, build/up/seed fixture, chạy all tests, CLI run/verify, dừng từng DB để kiểm lỗi, bật lại rồi dừng namespace; giữ volume test, không xóa volume khác. Evidence ở `docs/evidence/fixture/`. Smoke connectors độc lập: `./project.sh --project bda501-smoke-new up` rồi `./project.sh --project bda501-smoke-new smoke`; probe chỉ tạo/xóa bảng và collection `connector_probe` trong namespace đó.

## An toàn và lỗi thường gặp

- Seed mặc định **chỉ vào hai nguồn trống**; không có truncate/drop tự động. Hai marker phải ready và cùng source ID. Seed không phải distributed transaction; lỗi một nguồn có thể để lại prefix MongoDB. Xem `docs/seed-recovery.md`.
- Run ID: `[A-Za-z0-9][A-Za-z0-9_-]{0,63}`; không slash/dot; thư mục đã dùng luôn bị từ chối, kể cả run lỗi. Đổi ID, không ghi đè evidence.
- `run` không tự khởi động DB: chạy `up` trước. DB lỗi/credential sai/pending metadata làm exit khác 0, không metrics success mới. `status` xem containers; `down` dừng nhưng giữ volumes.
- Không publish DB ports. Spark chỉ được SELECT/read; seed-job riêng có write credentials. CSV chỉ mount cho downloader/profile/seed/verifier; ingest không có raw CSV mount.
- `permission denied` Docker: kiểm quyền Docker của session host. Không dùng sudo để tạo output rồi để file root-owned. Entry point map host UID/GID và hạ quyền trước chạy Python/Spark.
- `No module named ...` sau sửa mã: build lại image; tests mount source hiện tại nhưng CLI chạy package đã build.
- Native Hadoop warning dùng thư viện Java là thông báo dự kiến, không có nghĩa Hadoop host đang được sử dụng. Không cần khởi động HDFS/YARN.
- Manifest thay đổi trong lúc chạy bị từ chối; vẫn phải giữ DB bất biến. Không đảm bảo snapshot giao dịch xuyên hai DB hay phát hiện được mọi sửa đổi đồng thời không đổi marker.
- Verifier đối chiếu toàn dữ liệu trong bộ nhỏ, thu thập dữ liệu về driver. Phù hợp phạm vi đồ án này, chưa phải giải pháp scale-out cho dữ liệu lớn.

## Hồ sơ và bàn giao

- `docs/report/BaoCao.docx`, `BaoCao.pdf` và nguồn Markdown.
- `docs/slides/ThuyetTrinh.pptx`, speaker notes; `docs/demo/` cho demo và Q&A.
- `docs/reproducibility.md`: bằng chứng clone sạch cùng host.
- `docs/release-checklist.md`: gate nghiệm thu và giới hạn.
- Tên/MSSV 4 thành viên đã điền theo ảnh, lưu ở `docs/team.json`. Giảng viên: **PGS.TS. Phan Duy Hùng**. Rubric/mẫu bìa chưa được cung cấp; nhóm đối chiếu trước khi nộp.

## Nguồn dữ liệu và điều kiện sử dụng

Nguồn: GroupLens, MovieLens ml-latest-small. Ghi nhận F. Maxwell Harper và Joseph A. Konstan (2015), *The MovieLens Datasets: History and Context*, ACM TiiS 5(4), Article 19, DOI 10.1145/2827872. Điều kiện đầy đủ ở `data/manifests/upstream-README.txt`, excerpt và checksum ở `data/manifests/source.json`. Dữ liệu phục vụ nghiên cứu, không hàm ý University of Minnesota/GroupLens bảo trợ; dùng thương mại cần xin phép theo README. Trích dữ liệu trong evidence/hồ sơ tiếp tục chịu cùng điều kiện. Không commit CSV/ZIP gốc, output hàng loạt, `.env` hoặc DB volumes. Không tự áp giấy phép phần mềm cho dữ liệu nguồn.
