# MovieLens → MySQL + MongoDB → Spark → HDFS

Đồ án BDA501 minh họa batch ingestion từ hai hệ nguồn: danh mục phim trong MySQL và ratings trong MongoDB. Spark đọc hai database bằng connector, ghi snapshot Parquet lên HDFS, đọc lại snapshot trước khi transform, rồi ghi report canonical lên HDFS. Một tiến trình verifier độc lập đọc lại và đối chiếu dữ liệu, report HDFS và bản export trên host.

Đây là project học tập chạy trên **một host**. Spark chạy `local[2]`; HDFS trong Docker Compose chỉ có một NameNode và một DataNode, không có HA/failover. Không tuyên bố benchmark, tính sẵn sàng production hay khả năng chịu lỗi node.

## Mục tiêu và luồng dữ liệu

```mermaid
flowchart LR
  CSV[MovieLens CSV] -->|seed một lần| MYSQL[MySQL: movies]
  CSV -->|seed một lần| MONGO[MongoDB: ratings]
  MYSQL -->|read-only connector| SPARK["Spark local[2]"]
  MONGO -->|read-only connector| SPARK
  SPARK -->|ghi snapshot Parquet| RAW[HDFS: raw/movies + raw/ratings]
  RAW -->|đọc lại trước transform| SPARK
  SPARK -->|ghi report canonical| REPORT[HDFS: report/movies]
  REPORT -->|read-back + independent verification| VERIFY[Verifier riêng]
  CSV --> VERIFY
  MYSQL --> VERIFY
  MONGO --> VERIFY
  REPORT -->|export byte-match| HOST["outputs/<run-id>/"]
```

CSV được dùng để tải/seed dữ liệu và làm đầu vào kiểm toán cho verifier. Spark ingest đọc MySQL/MongoDB; nó không đọc CSV thay cho database. HDFS chạy trong mạng Compose riêng, không dùng Hadoop/HDFS host.

### Quy tắc report

Report có đúng bốn cột `movie_id,title,rating_count,avg_rating`, một dòng cho mỗi phim. Ratings được group trước rồi LEFT JOIN vào toàn bộ danh mục. Phim không có ratings vẫn có `rating_count=0` và `avg_rating=NULL` (ô CSV để trống), không thay NULL bằng 0. Title được giữ nguyên, gồm dấu phẩy, dấu nháy, Unicode và khoảng trắng.

Mỗi `run-id` chỉ được dùng một lần, kể cả run thất bại. Không xóa hoặc ghi đè run cũ để chạy lại; hãy chọn ID mới. Lỗi không được tạo metrics success giả, còn artifacts dở dang được giữ làm bằng chứng.

## Evidence đã kiểm chứng

Hai run MovieLens `hdfs-accept-20261222-b` và `hdfs-accept-20261222-c` đã chạy và được verifier độc lập xác nhận trên HDFS:

- 9.742 phim, 100.836 ratings, 610 users, 18 phim chưa chấm.
- Manifest nguồn SHA-256: `696d65a3dfceac7c45750ad32df2c259311949efec81f0f144fdfb91ebc9e436`.
- Canonical HDFS report SHA-256 của cả hai run: `b4c16b4f923981e6ccb4ed63f8110caad3cc27db141daf11337ac55cfbb78cef`.
- So sánh toàn report: title/count chính xác, average sai số tuyệt đối tối đa `1e-9`; hai file report giống byte. Movie `1076` còn nguyên với count `0` và average NULL.
- Runtime được gắn với code revision `44102b53c760f6ba19198eda0f55eb6a747ec4a7`, Spark `3.5.10`, Hadoop client `3.3.4`, HDFS server Hadoop `3.4.3` được pin digest. Provenance không được suy ra từ Docker tag mutable.
- Fresh Compose acceptance: 165 unit passed; 8 integration passed, 1 skipped; 4 E2E passed. Sáu kịch bản lỗi bị từ chối ở stage/type/cause đã định; sentinel tồn tại qua Compose down/up. Chi tiết nằm trong `docs/evidence/fixture/`.
- Tái lập từ clone sạch cùng host: tải lại dataset, dùng credentials/DB volumes/output mới, chạy `repro-01` và verify 9.742 report rows. Docker build layer cache được tái sử dụng; đây không phải build không cache hoặc thử trên máy khác. Containers dừng, volumes repro được giữ.

Evidence chi tiết: `docs/evidence/accepted-run.json`, `docs/evidence/hdfs-accept-20261222-b/`, `docs/evidence/hdfs-accept-20261222-c/`, `docs/evidence/fixture/` và `docs/evidence/reproducibility.json`. Các số liệu thuộc manifest đã nêu; dữ liệu `ml-latest-small` có thể thay đổi trong các lần tải sau.

## Yêu cầu

- Linux x86_64 đã được kiểm chứng; Bash, Git, Python 3, Docker Engine và Docker Compose v2.
- Tài khoản host có quyền dùng Docker. Internet cần khi tải image/phụ thuộc lần đầu và khi tải dataset.
- Không cần cài Java, Spark, Hadoop, MySQL hoặc MongoDB trên host; runtime và database chạy trong container.
- Cần đủ RAM/dung lượng cho Spark, hai database và HDFS volumes. Project chưa xác lập ngưỡng tài nguyên tối thiểu được bảo đảm.
- Windows/macOS và máy thành viên khác chưa được kiểm chứng. Tái lập cùng host không chứng minh tương thích đa máy.

Kiểm tra các lệnh cần thiết trước khi setup:

```bash
git --version
python3 --version
docker --version
docker compose version
docker info >/dev/null && echo "Docker daemon accessible"
```

Bốn lệnh đầu phải in phiên bản; lệnh cuối xác nhận tài khoản hiện tại truy cập được Docker daemon. Nếu `docker info` lỗi, hãy xử lý trạng thái daemon/quyền Docker theo hướng dẫn của distro trước; `project.sh` gọi Docker trực tiếp và không tự thêm `sudo`.

## Chạy lần đầu từ checkout sạch

Thay `<REPOSITORY_URL>` bằng địa chỉ clone repository. Chạy lệnh tại thư mục gốc project:

```bash
git clone <REPOSITORY_URL> movielens-spark-ingestion
cd movielens-spark-ingestion

# Tạo credentials cục bộ; nếu .env đã tồn tại thì không chạy lại.
./project.sh init

# Chọn tên namespace mới nếu bda501-demo đã có dữ liệu không rõ nguồn gốc.
PROJECT=bda501-demo
./project.sh --project "$PROJECT" build
./project.sh --project "$PROJECT" up
./project.sh --project "$PROJECT" download
./project.sh --project "$PROJECT" profile
./project.sh --project "$PROJECT" seed --dataset movielens

# Dùng run ID chưa từng dùng trong namespace này; mỗi ID chỉ chạy một lần.
RUN_ID="readme-demo-$(date -u +%Y%m%dT%H%M%SZ)"
./project.sh --project "$PROJECT" run --dataset movielens --run-id "$RUN_ID"
./project.sh --project "$PROJECT" verify --run-id "$RUN_ID"
```

`init` sinh `.env` với quyền `0600`, không hiển thị giá trị credentials và từ chối ghi đè file đã có. `.env` bị Git ignore; không commit hoặc gửi file này. Credentials dùng chung trong checkout, còn Compose volumes tách theo project name.

`download` tải archive MovieLens qua HTTPS, kiểm tra định dạng/checksum và không ghi đè dữ liệu đã có. `profile` kiểm tra CSV trước khi seed. `seed` chỉ ghi vào hai database trống; không seed lần hai để “refresh”. Nếu volume đã có dữ liệu/marker ready thì bỏ qua bước seed. Muốn có DB/HDFS hoàn toàn mới, chọn Compose project name mới; không xóa volumes cũ.

`run` tự chờ MySQL, MongoDB, NameNode và DataNode sẵn sàng trước khi chạy. `verify` cũng khởi động/chờ các dịch vụ cần thiết. Có thể xem trạng thái trước:

```bash
./project.sh --project "$PROJECT" status
./project.sh --project "$PROJECT" hdfs-status
./project.sh --project "$PROJECT" hdfs-smoke
```

`hdfs-smoke` tạo rồi xóa file kiểm tra trong `_smoke` path riêng của project; không xóa dữ liệu run. `hdfs-status` báo trạng thái HDFS và DataNode.

## Đường dẫn và kết quả

Với run ID `RUN_ID`, đường dẫn canonical trong HDFS là:

```text
hdfs://namenode:9000/bda501/movielens/runs/RUN_ID/
  raw/movies/       # snapshot Parquet đọc từ MySQL
  raw/ratings/      # snapshot Parquet đọc từ MongoDB
  report/movies/    # report CSV canonical
```

`namenode:9000` là địa chỉ nội bộ của Compose network, không phải địa chỉ truy cập trực tiếp từ host. Xem HDFS bằng container công cụ:

```bash
docker compose --project-name "$PROJECT" run --rm --no-deps hdfs-tools \
  hdfs dfs -ls -R "/bda501/movielens/runs/$RUN_ID"
```

Trên host, `outputs/$RUN_ID/` chứa lifecycle/audit artifacts, schema, verification và bản report export tiện dụng:

```text
outputs/<run-id>/
  state.json                 # running → success hoặc failed
  failure.json               # xuất hiện khi run lỗi
  audit.json                 # audit độc lập từ dữ liệu đã đọc
  metrics.json               # chỉ công bố success sau các gate của pipeline
  verification.json          # kết quả verifier riêng
  report/schema.json
  report/movies/part-*.csv   # bản export, phải byte-match report HDFS
```

Raw Parquet snapshots nằm trong HDFS named volume, không được chép thành `outputs/raw` trên host. Verifier đọc HDFS canonical report/snapshots, DB và CSV nguồn. Mở CSV sau khi verify; không chỉnh tay trước khi kiểm tra.

Nếu run lỗi, đọc `state.json` và `failure.json`; không diễn giải lỗi thành kết quả thành công. Run ID đã được claim không được tái sử dụng. Chọn ID mới sau khi xử lý nguyên nhân.

## Kiểm thử và acceptance

Để kiểm toàn luồng trên host bằng namespace fixture mới, chạy sau `init`:

```bash
python3 scripts/acceptance.py
```

Acceptance build image, chạy unit/integration/E2E, tạo fixture, xác nhận HDFS read/write, chạy negative cases, kiểm persistence qua Compose down/up và quét hygiene/secret trong phạm vi đã công bố. Script tạo tên project riêng, dừng containers sau đó nhưng giữ named volumes; không dùng namespace MovieLens và không xóa volumes cũ. Evidence ghi vào `docs/evidence/fixture/`.

Fixture có 3 phim và 3 ratings; report mong đợi `(1, 2, 4.5)`, `(2, 1, 2.5)`, `(3, 0, NULL)`. `1 skipped` trong integration suite là test opt-in, không được tính vào số passed.

## Dừng, khởi động lại và dữ liệu persistent

```bash
./project.sh --project "$PROJECT" down
./project.sh --project "$PROJECT" up
./project.sh --project "$PROJECT" status
```

`down` dừng/xóa containers và network của Compose project nhưng **giữ nguyên named volumes** chứa DB/HDFS data. Khởi động lại cùng project name sẽ dùng lại volumes đó. `docker compose down -v` có tính phá hủy và xóa volumes của namespace; không dùng nếu cần giữ dữ liệu hoặc evidence.

## Bảo mật và giới hạn

- MySQL, MongoDB và HDFS không publish cổng nghiệp vụ ra host; containers giao tiếp qua mạng Compose riêng.
- Spark ingest chỉ có tài khoản đọc DB; seed-job dùng credentials ghi riêng. CSV nguồn không được mount vào Spark ingestion.
- Đây là biện pháp cho demo local, không thay TLS, secrets manager, backup hoặc chính sách production.
- HDFS chỉ có một NameNode/DataNode, `dfs.replication=1`; không có HA, failover hay bảo đảm chịu lỗi node.
- Hai database được seed từ MovieLens để minh họa connectors, không phải kiến trúc nguồn vận hành chính thức của GroupLens.
- Verifier thu thập dữ liệu về driver để so sánh đầy đủ; phù hợp dataset nhỏ này, không phải giải pháp scale-out.
- Không có transaction/snapshot nhất quán xuyên MySQL, MongoDB và HDFS; giả định nguồn không đổi trong khi run.
- Chưa có benchmark chứng minh Spark nhanh hơn Python hoặc throughput/latency production.

## Tài liệu và cấu trúc hồ sơ

- `docs/reproducibility.md` — cách tái lập và giới hạn kết quả cùng host.
- `docs/demo/demo.md`, `docs/demo/qa.md` — kịch bản demo và câu hỏi phản biện.
- `docs/report/BaoCao.md`, `BaoCao.docx`, `BaoCao.pdf` — báo cáo học thuật.
- `docs/slides/ThuyetTrinh.pptx`, `ThuyetTrinh.pdf` — slide và bản trình chiếu.
- `docs/release-checklist.md`, `docs/evidence/` — release gates và bằng chứng.
- `docs/seed-recovery.md` — xử lý trường hợp seed dở dang.

Thông tin nhóm/giảng viên: `docs/team.json`. Rubric/mẫu bìa của trường chưa được cung cấp; cần đối chiếu riêng trước khi nộp.

## Nguồn dữ liệu

Nguồn là MovieLens `ml-latest-small` của GroupLens. Archive thực tế được nhận diện bằng manifest/checksum, không chỉ bằng tên “latest”. Điều kiện sử dụng đầy đủ nằm ở `data/manifests/upstream-README.txt` và `docs/evidence/<run-id>/source.json`. Bài tham khảo: F. Maxwell Harper và Joseph A. Konstan (2015), *The MovieLens Datasets: History and Context*, ACM TiiS 5(4), Article 19, DOI `10.1145/2827872`. Dữ liệu phục vụ nghiên cứu; không hàm ý GroupLens/University of Minnesota bảo trợ. Dữ liệu nguồn không được đóng gói trong Git.
