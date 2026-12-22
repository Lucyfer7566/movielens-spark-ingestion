# MovieLens Spark Ingestion — Implementation Plan

> **Lịch sử:** Plan này mô tả runtime trước khi yêu cầu Hadoop/HDFS được chốt. Không dùng nó làm kiến trúc hiện hành cho HDFS; thay vào đó dùng `docs/superpowers/specs/2026-12-21-hdfs-intermediate-design.md` và `docs/superpowers/plans/2026-12-21-hdfs-intermediate-plan.md`. Các checkbox/evidence bên dưới chỉ phản ánh trạng thái cũ.

> **For agentic workers:** REQUIRED SUB-SKILL: Use `superpowers:executing-plans` to implement this plan task-by-task. Steps use checkbox (`- [x]`) syntax for tracking. Một người thực thi; một reviewer độc lập rà cuối. Không chờ nhóm chia việc.

**Goal:** Hoàn thành và kiểm chứng đồ án «Ingest data from MySQL, MongoDB to Spark», gồm code chạy bằng Compose, báo cáo Word/PDF, PPTX và hướng dẫn demo.

**Architecture:** Hai CSV được seed vào MySQL và MongoDB. Job PySpark đọc trực tiếp DB qua hai connector, ghi snapshot Parquet rồi nhóm/nối thành báo cáo theo phim; các phép kiểm độc lập đối chiếu từ CSV tới output. Compose đóng gói runtime; Git lưu code và hồ sơ, không lưu dữ liệu/secret hàng loạt.

**Tech Stack:** Docker Engine/Compose, Python/PySpark, Java, MySQL, MongoDB, pytest, Git; python-docx, python-pptx, LibreOffice/Poppler để tạo và kiểm hồ sơ.

**Spec:** `docs/specs/project-spec.md` là nguồn quyết định; bản đề xuất trước tại `/home/ducna/projects/bigdata/docs/superpowers/plans/2026-12-06-bda501-mysql-mongodb-spark.md` là bối cảnh. Không thay bản đề xuất cũ khi thực hiện plan này.

**Trạng thái:** Đã thực thi và kiểm chứng phạm vi kỹ thuật; xem docs/release-checklist.md và docs/evidence/release-summary.json. Giữ lịch sử đề xuất dưới đây làm bối cảnh.

## 0. Cách đọc và quyền thực hiện

Plan này ghi việc assistant sẽ làm, theo thứ tự phụ thuộc; không phải báo cáo đã làm. Sau khi duyệt, thực hiện liên tục, cập nhật checkbox và nhật ký `docs/implementation-log.md`, không hỏi lại sau mỗi task. Chỉ dừng hỏi khi cần quyền hệ thống, thao tác phá hủy dữ liệu có sẵn, thay phạm vi, thiếu thông tin định danh bắt buộc hoặc tạo/push remote.

Lệnh shell của host được thực hiện qua `flatpak-spawn --host` nếu phiên assistant còn ở sandbox. Lệnh bên dưới viết theo góc nhìn terminal host tại repository. Không cài database/Spark lên host hoặc can thiệp cụm Hadoop.

### Hiện trạng đã kiểm tra

- Repository: `/home/ducna/projects/movielens-spark-ingestion/`, Git chưa có commit trên `main`; có identity local và đăng nhập GitHub.
- Docker daemon truy cập được: Engine `29.1.3`, Compose `2.40.3`, host `x86_64`.
- Có LibreOffice và `pdftoppm`; RAM tổng khoảng 15 GiB, ổ đĩa còn khoảng 193 GB tại lần kiểm tra. Chưa đo mức dùng của pipeline.
- Chưa có rubric riêng, tên/MSSV bốn thành viên hoặc mẫu bìa. Dùng placeholder được đánh dấu để người dùng điền; không tự bịa.

## Global Constraints

1. Root project cố định như trên; không đụng thư mục tài liệu BDA501 ngoài việc đọc tham khảo.
2. Chỉ batch toàn phần, Spark `local[2]`, một bảng và một collection; không bổ sung chức năng ngoài spec.
3. Bộ runtime đã smoke test ở Task 2: Python 3.12.16, Java 17.0.21.1 (Debian), Spark 3.5.10/Scala 2.12, MySQL 8.4.13, MongoDB 8.0.40. Java 11 là đề xuất ban đầu; image Python 3.12 slim Bookworm có thể cài OpenJDK 17 trực tiếp và tài liệu Spark 3.5 xác nhận hỗ trợ Java 17. **Ruling:** dùng JDK 17 đã kiểm thử, không thêm một lớp cài JDK 11 riêng. Rủi ro nếu sai: nếu rubric bắt buộc Java 11, cần đổi runtime và chạy lại smoke test hai connector trước khi tiếp tục.

4. DB có healthcheck, credentials riêng seed/read; không publish cổng ra host mặc định. Chỉ mount CSV cho seed; image job và build context không chứa dataset gốc.
5. JAR và dependency JVM bắc cầu được đóng vào image trong lúc build, không tải lúc demo. Không chỉ tải mỗi Mongo connector JAR mà bỏ driver phụ thuộc. Pin dependency Python và ghi digest image thực dùng.
6. Các lệnh chuẩn chỉ dùng Docker/Compose và shell host; không buộc thành viên cài Python/Java riêng. Công cụ tạo hồ sơ dùng venv riêng, không sửa Python của Hermes hoặc venv Hadoop.
7. Không làm yếu TLS để tải dataset/dependency, không log secrets, không commit `.env`, archive dữ liệu, DB volume hoặc output hàng loạt.
8. Kiểm thử RED → GREEN cho logic mới; negative tests dùng namespace test riêng. Không xóa volume hoặc dừng container ngoài project.
9. Cả report và slides dùng số liệu cùng một run đã đối chiếu. Không trình bày số dự kiến như kết quả thật.
10. Không tự tạo repository remote/push. Có thể commit local theo mốc; người dùng duyệt remote ở cuối.

## Review Focus

- CSV Unicode/quoted-comma, null hoặc cast cắt phần lẻ của ID: kiểm chính xác và từ chối sai ở Task 3/5.
- Seed dở dang hai DB: không ready, ingest từ chối, phục hồi riêng namespace ở Task 4/7.
- Mất nguồn, quyền đọc hoặc thiếu JAR bắc cầu: action thật thất bại rõ, không có success marker ở Task 2/5/7.
- Aggregate làm rơi phim không rating hoặc số dòng đúng nhưng nội dung sai: fixture đầy đủ và đối chiếu Python độc lập ở Task 6/8.
- Tái lập giả do dùng lại volume/cache/output cũ: clone + Compose namespace khác, kiểm output/quyền ở Task 9.

## 1. Sơ đồ file và giao diện công việc

```text
movielens-spark-ingestion/
  project.sh                         # Giao diện thao tác host, không yêu cầu Python host
  compose.yaml
  Dockerfile
  .dockerignore / .gitignore / .env.example
  requirements/{runtime,dev,documents}.txt
  docker/{fetch-jars.sh,init-mysql.sql,init-mongo.js}
  scripts/{download_data.py,profile_data.py,seed.py,verify_run.py,smoke_connectors.py}
  src/movielens_ingest/
    __init__.py
    config.py                        # Đọc env, che secrets, kiểm run-id
    contracts.py                     # Kiểm hợp đồng DataFrame
    sources.py                       # JDBC/Mongo readers
    transforms.py                    # Group/left join; không I/O
    pipeline.py                      # Điều phối, output và exit status
  tests/{unit,integration,e2e}/
  tests/fixtures/{movies.csv,ratings.csv}
  data/{raw,manifests}/               # Ignore CSV/ZIP; manifest có thể chọn lưu
  outputs/<run-id>/                  # Ignore
  docs/
    specs/project-spec.md
    superpowers/plans/2026-12-21-execution-plan.md
    implementation-log.md
    evidence/<run-id>/               # Bằng chứng tuyển chọn, đã che secrets
    report/{BaoCao.md,BaoCao.docx,BaoCao.pdf}
    slides/{outline.md,ThuyetTrinh.pptx}
    demo/{demo.md,qa.md}
    architecture/                   # SVG/PNG cho report và slides
  tools/documents/                    # Script/spec tạo lại hồ sơ
  README.md
```

**Giao diện thống nhất:** `project.sh` nhận `init`, `build`, `up`, `download`, `profile`, `seed`, `smoke`, `run`, `test`, `verify`, `down`, `status`. Tùy chọn chung `--project NAME`; tên project mặc định `bda501-movielens`, fixture dùng `bda501-fixture`, tái lập dùng `bda501-repro`. `seed --dataset fixture|movielens`; `run --dataset … --run-id ID`; `verify --run-id ID`. Truyền tham số bằng mảng Bash, không `eval`. `init` chỉ tạo `.env` và thư mục cần thiết, không ghi đè file đang có; credential ngẫu nhiên sinh một lần và không in ra log. Mọi command lỗi trả khác 0. Không có reset tự động trong luồng chuẩn.

**Hàm chính:** `read_movies(spark, config) -> DataFrame`; `read_ratings(spark, config) -> DataFrame`; `validate_sources(movies, ratings) -> dict`; `aggregate_ratings(ratings) -> DataFrame`; `build_report(movies, ratings_by_movie) -> DataFrame`; `run_pipeline(config, dataset: str, run_id: str) -> dict`. CLI gọi code trong package cài vào image để không lệ thuộc cwd/PYTHONPATH.

## 2. Các task — thực hiện đúng thứ tự

### Task 1 — Thiết lập repository và hợp đồng thao tác

**Files:** `.gitignore`, `.dockerignore`, `README.md`, `docs/implementation-log.md`, `.env.example`, metadata package; giữ hai tài liệu đã tạo. **Phụ thuộc:** duyệt plan. **Đầu ra:** Git baseline và branch triển khai.

- [x] Kiểm `git status`, bảo toàn file người dùng, kiểm không có remote ngoài ý muốn. Tạo initial commit chỉ gồm tài liệu và ignore đã rà; tạo branch `feat/movielens-ingestion` từ baseline. Vì repo chưa có commit, không dùng worktree trước baseline; repository này đã là workspace riêng.
- [x] Chốt danh sách file, CLI và schema theo spec; ghi log ngày bắt đầu, phạm vi, hiện trạng và quyết định. Không áp dụng lịch sáu buổi như một hứa hẹn thời gian.
- [x] Tạo `.gitignore`/`.dockerignore`; dùng `git check-ignore --no-index` với `.env`, `data/raw/probe.csv`, `outputs/probe/metrics.json`, `.venv/probe`, `__pycache__/probe` để xác nhận bị loại. Kiểm fixture/docs không bị loại nhầm.
- [x] Commit local `chore: initialize project contracts and execution ledger`. **Đạt:** branch riêng, không có secret/dataset được staged, lịch sử và plan sẵn sàng.

### Task 2 — Compose, runtime và hai đường kết nối thật

**Files:** `compose.yaml`, `Dockerfile`, `docker/*`, `requirements/runtime.txt`, `project.sh`, `scripts/smoke_connectors.py`. **Consumes:** schema/CLI. **Produces:** image chứa Python/Java/Spark, JAR bắc cầu, DB roles và smoke command.

- [x] Tra tài liệu chính thức cho bộ phiên bản trong Constraints; ghi URL và tọa độ artifact. Chọn base image có nguồn vendor, kiểm digest; khóa patch/digest thực tế đã dùng sau smoke. Không âm thầm dùng `latest`.
- [x] Tạo Compose cho `mysql`, `mongo`, `spark-job`; `spark-job` có thể chạy command một lần, không thành DB/service chạy nền. Tạo credentials seed/read, healthchecks và volumes theo project; image cài package ứng dụng và dependencies. Build context bỏ data/output/secrets; seed dùng mount read-only riêng.
- [x] Viết `project.sh init/build/up/status/down` trước; `bash -n project.sh`, `docker compose config --quiet` phải đạt, `init` lần hai không thay `.env`. Không lưu output `compose config` đã render secret vào evidence.
- [x] Build và bật namespace fixture. Chạy Spark version + `spark.range(3).count()` = 3. Chạy smoke trước khi có probe phải báo nguồn rỗng/thiếu probe; thêm probe vào DB test rồi đọc bằng JDBC và Mongo, assert giá trị cụ thể, không chỉ `.load()`.
- [x] Kiểm `spark-job` không mount raw CSV, read role đọc được nhưng không có quyền ghi; credentials không xuất hiện trong log. Ghi `software-versions.json`, image digest và log smoke đã che thông tin nhạy cảm.
- [x] Commit `feat: add container runtime and verified database connectors`. **Đạt:** hai Spark action đọc thật; nếu thiếu driver/quyền/schema thì sửa tại task này, không chuyển sang toàn dataset.

### Task 3 — Dữ liệu nguồn, profile và fixture

**Files:** `scripts/download_data.py`, `scripts/profile_data.py`, `tests/fixtures/*`, `tests/unit/test_profile.py`; CLI `download/profile`. **Produces:** hai CSV và `data/manifests/source.json` có ID/hash/số đếm/các kiểm tra.

- [x] Viết test fixture: 3 phim, 3 rating, 1 phim chưa chấm; Unicode và title có dấu phẩy giữ nguyên. Test âm: ID `1.5`/rỗng/`null`, rating `NaN`, 0, 5.5; khóa trùng, rating mồ côi và hai file rỗng phải fail. Danh mục có phim/rating rỗng phải pass.
- [x] Chạy `./project.sh test --suite unit` RED đúng do profile chưa có, sau đó implement parse/profile. Không chia dòng bằng dấu phẩy thủ công. Tiêu đề dài quá hợp đồng cũng được báo trước seed.
- [x] Thêm tải ZIP từ GroupLens bằng HTTPS mặc định có kiểm TLS; kiểm entry ZIP, chỉ lấy hai CSV/README; ghi hash ZIP, hash hai file, timestamp UTC, URL và trích điều kiện license vào manifest. README upstream được lưu để tra điều kiện đầy đủ.
- [x] Chạy `download`, `profile`, rồi unit test PASS. SHA-256 ZIP quan sát được trùng `696d65a3dfceac7c45750ad32df2c259311949efec81f0f144fdfb91ebc9e436`; profile thật là 9.742/100.836/18.
- [x] Tạo manifest không có đường dẫn máy; raw CSV nằm trong ignore. Commit code, fixture và provenance README/manifest, không commit CSV/ZIP gốc. **Đạt:** dataset xác định được và parser test pass.

### Task 4 — Seed kiểm soát và bằng chứng CSV → DB

**Files:** `scripts/seed.py`, `tests/integration/test_seed.py`, bổ sung CLI `seed`. **Consumes:** profile/manifest. **Produces:** hai DB có dữ liệu và manifest ready trong DB.

- [x] Viết integration test fail: seed fixture cho đúng 3/3; seed lần hai bị từ chối; file lỗi không ghi vào cả hai nguồn. Định nghĩa readiness: một record metadata trong mỗi DB mang cùng source manifest ID, chỉ đánh dấu ready sau đối chiếu cả hai nguồn; ingest yêu cầu cả hai ID bằng nhau. Metadata không phải nguồn nghiệp vụ thứ ba.
- [x] Implement seed, validation trước ghi, batch insert, unique index và metadata. Nguồn không trống thì từ chối mặc định, không có truncate/drop tự động. Nếu một nguồn lỗi giữa chừng, không ready; không tuyên bố seed là distributed transaction.
- [x] Kiểm integration test PASS và số đếm SQL/Mongo. Đối chiếu **toàn fixture** gồm giá trị, không chỉ counts. Chạy thử trường hợp seed dở dang trong namespace disposable; ghi cách phục hồi namespace đó, không đụng volume khác.
- [x] Commit `feat: seed validated datasets with source readiness markers`. **Đạt:** seed lặp an toàn, metadata thống nhất, không ingest nguồn dở dang.

### Task 5 — Ingest, snapshot, validation và run lifecycle

**Files:** `src/movielens_ingest/{config,contracts,sources,pipeline}.py`, `tests/unit/test_config.py`, `tests/integration/test_ingest.py`; CLI `run`.

- [x] Viết test fail cho run ID sai/path traversal, ID đã dùng, metadata hai nguồn không khớp, dữ liệu rỗng trái hợp đồng, duplicate/orphan sau đọc. Hợp lệ: `[A-Za-z0-9][A-Za-z0-9_-]{0,63}`; không chứa separator, không ghi đè output cũ.
- [x] Implement readers JDBC/Mongo và explicit schema; đọc metadata ready, ghi Parquet hai nguồn rồi đọc snapshot lại để dùng các bước sau. Kiểm hợp đồng trên bản đã đọc, không tin index DB thay cho validation. Đếm trường null do cast/parse thay vì làm mất dòng. Từ chối nguồn thay manifest giữa lúc đo; nguồn không được ghi trong bài demo.
- [x] Khi reserve run-dir thành công, tạo trạng thái running; bắt lỗi ghi failure log đã che credentials, exit khác 0. Không tạo success metrics trước kiểm chứng. Mọi output trong đúng run-dir; run tồn tại từ chối trước đọc DB.
- [x] Chạy integration fixture: xác nhận count và toàn bộ dữ liệu Parquet bằng nguồn; container không có raw mount. Hai snapshot có thể đọc lại độc lập. Giữ record order không phải điều kiện.
- [x] Commit `feat: ingest two databases into validated run snapshots`. **Đạt:** có snapshot đúng dữ liệu và lỗi không bị báo thành công.

### Task 6 — Tổng hợp báo cáo và bộ kiểm toán độc lập

**Files:** `src/movielens_ingest/transforms.py`, `scripts/verify_run.py`, `tests/unit/test_transforms.py`, `tests/unit/test_verifier.py`; hoàn tất `pipeline.py`, CLI `verify`.

- [x] Viết fixture test fail: kết quả theo `(movie_id,count,avg)` đúng `[(1,2,4.5),(2,1,2.5),(3,0,None)]`; bảo toàn title; nhóm không rating giữ NULL; toàn ratings rỗng vẫn giữ danh mục.
- [x] Implement `aggregate_ratings`, `build_report`; group trước LEFT JOIN; report bốn cột. Kiểm số dòng, uniqueness, tổng count và khoảng điểm. CSV có header; avg trống là NULL; manifest mô tả schema và format.
- [x] Viết verifier độc lập dùng CSV module/Python chuẩn, không gọi lại hàm Spark để tạo expected. Đối chiếu đầy đủ report nhỏ và mẫu cố định tối đa 10 movie IDs của MovieLens gồm ít nhất một phim chưa chấm. Kiểm title/count/avg với `abs_tol=1e-9`; mẫu ratings theo cặp khóa cố định so CSV–DB–Parquet. Đối chiếu raw có thể dùng PyArrow trong môi trường test, không bắt host cài thư viện.
- [x] Test verifier phải phát hiện report sai avg/title dù counts toàn cục không đổi. Đọc lại output report trước khi đánh dấu success, ghi metrics cuối gồm source ID/versions/timestamp/các số đếm và kiểm tra.
- [x] Chạy unit + integration fixture PASS, commit `feat: produce audited per-movie report and run metrics`. **Đạt:** counts và nội dung có kiểm tra độc lập.

### Task 7 — E2E và các trường hợp lỗi bắt buộc

**Files:** `tests/e2e/test_pipeline.py`, `docs/evidence/fixture/`, bổ sung log/test command. **Phụ thuộc:** Task 2–6.

- [x] Chạy fixture qua seed → hai DB → Spark → report; xác nhận 3/3/1 và expected ba dòng, lưu test result.
- [x] Trong namespace test riêng: dừng từng DB lần lượt, test credential sai, metadata chưa ready, run ID cũ. Mong đợi exit khác 0, không success metrics mới và không làm thay đổi run thành công cũ. Bật lại đúng DB sau test.
- [x] Chạy toàn suite: `./project.sh test --suite all`. Kiểm test không xóa volume môi trường MovieLens, không dùng dữ liệu đã seed trước để pass giả. Quét log tìm secret bằng script kiểm không in giá trị bí mật.
- [x] Ghi tổng test thực tế và câu lệnh; không ghi số PASS dự kiến. Commit `test: cover end-to-end ingestion and failure modes`. **Đạt:** đủ happy/negative path, logs không rò secret.

### Task 8 — Run MovieLens và chốt evidence chuẩn

**Files:** `docs/evidence/<accepted-run-id>/*`, output ignored. **Consumes:** downloaded data/manifest và code đã test.

- [x] Dùng namespace MovieLens riêng; seed vào DB trống; lưu source counts và manifest ID.
- [x] Chạy `./project.sh run --dataset movielens --run-id movielens-01`, rồi `./project.sh verify --run-id movielens-01`. Job ingest không được cấp raw CSV; verifier riêng có thể đọc CSV để đối chiếu.
- [x] Nếu đúng ZIP tham chiếu, xác minh 9.742 report rows, 100.836 lượt cộng dồn, 18 phim chưa chấm. Đối chiếu mẫu values và tất cả invariants, ghi observed chứ không thay output bằng expected.
- [x] Chạy ingest lần hai ID `movielens-02` trên cùng nguồn bất biến. So report theo movie_id, count/title exact, avg tolerance; không so bytes/metadata. Nếu sai, debug trước làm bản cuối hồ sơ.
- [x] Chọn một run làm `accepted-run-id`; evidence gồm source profile, version/digest, counts, metrics, test summary và verification summary. Lưu code commit đã chạy; chưa dùng final commit hash để tránh vòng lặp self-reference. Chỉ lưu trích dữ liệu khi phù hợp README/license, không copy cả dataset vào Git.
- [x] Commit `test: record verified MovieLens run evidence`. **Đạt:** có run thật và tái chạy nhất quán, đủ số liệu cho hồ sơ.

### Task 9 — README và tái lập từ clone sạch

**Files:** `README.md`, `docs/reproducibility.md`, evidence reproduction. **Phụ thuộc:** Task 8.

- [x] Viết README tiếng Việt: yêu cầu, nguồn, init/build/up/download/profile/seed/run/verify/test/down, output, chính sách seed/run-id, lỗi phổ biến, phạm vi và license nguồn. Không hướng dẫn Docker nhập môn dài; đưa lệnh copyable đã thử.
- [x] Commit phần cần clone trước; clone local sang thư mục scratch riêng và namespace `bda501-repro`; không dùng volume hoặc output cũ. Dataset tải lại/đối chiếu hash; image có thể tái dùng cùng digest nhưng ghi rõ cache được tái dùng, không gọi đó là kiểm thử build hoàn toàn không cache.
- [x] Chạy đúng README từ đầu đến report, verify và so kết quả MovieLens, xác nhận host mở/xóa file output được. Kiểm JAR không tải lúc ingest. Không sửa project chính để làm clone pass.
- [x] Ghi giới hạn «clone sạch trên cùng host», không nói đã kiểm Windows/macOS hay máy nhóm khác. Dừng containers namespace repro; xóa test volume chỉ khi xác nhận nó do lần test này tạo và không dùng chung, nếu không giữ nguyên và ghi log.
- [x] Commit `docs: add verified setup and reproducibility guide`. **Đạt:** tái lập đúng bằng instructions, không phụ thuộc runtime host ngoài Docker/shell.

### Task 10 — Báo cáo Word/PDF hoàn chỉnh

**Files:** `docs/report/BaoCao.md`, `tools/documents/build_report.py`, `docs/report/BaoCao.docx`, `docs/report/BaoCao.pdf`, sơ đồ dùng chung. **Consumes:** accepted-run evidence, không chỉ plan.

- [x] Chuẩn bị venv documents tách biệt theo skill Office, có python-docx; dùng LibreOffice host và Poppler để render. Không cài package vào Python Hermes/Hadoop. Ghi requirements để tái tạo hồ sơ.
- [x] Viết bản nội dung tiếng Việt có 7 phần: (1) lý do/mục tiêu/phạm vi; (2) dữ liệu và hợp đồng; (3) kiến trúc và công nghệ; (4) quy trình triển khai hai connector; (5) thiết kế test; (6) kết quả/đối chiếu/giới hạn; (7) kết luận và hướng phát triển. Phụ lục lệnh chạy, tài liệu tham khảo, quy định nguồn.
- [x] Bảng kết quả lấy trực tiếp từ accepted evidence; phân biệt source profile và quan sát Spark. Chèn sơ đồ luồng, bảng schema, fixture, CSV–DB–Parquet counts, negative test summary và tái lập. Không suy luận phim hay hơn hay Spark nhanh hơn.
- [x] Tạo DOCX có heading, caption, bảng, số trang, bìa placeholder nhóm 4 người rõ ràng. Không bịa họ tên/MSSV/giảng viên. Nội dung hoàn chỉnh kể cả khi metadata hành chính chưa được cung cấp.
- [x] Export PDF bằng LibreOffice; readback DOCX/PDF để so bảng/tiêu đề/số liệu; render kiểm từng trang về font tiếng Việt, bảng tràn và page break. Sửa rồi render lại; không dùng một PDF viết lại khác nội dung DOCX.
- [x] Commit `docs: add verified final report in Word and PDF`. **Đạt:** cả hai mở/đọc được, cùng nội dung và run ID; placeholder hành chính được liệt kê riêng cho người dùng.

### Task 11 — PPTX, speaker notes và kịch bản demo

**Files:** `docs/slides/{outline.md,ThuyetTrinh.pptx}`, `tools/documents/build_slides.py`, `docs/demo/{demo.md,qa.md}`.

- [x] Chốt 10 slide: đề tài/mục tiêu; lý do chọn MovieLens; phạm vi; dataset/schema; kiến trúc; cách đọc JDBC/Mongo; kiểm chứng dữ liệu; kết quả run thật; demo/tái lập; kết luận/giới hạn. Không lấp slide bằng code dài hay Docker tutorial.
- [x] Tạo PPTX bằng python-pptx, sơ đồ/biểu bảng dùng cùng evidence với Word; speaker notes cho từng slide. Thống nhất font/layout, biểu đồ chỉ mô tả kết quả ingestion, không tạo bảng xếp hạng gây mở rộng phạm vi.
- [x] Viết `demo.md`: cho xem hai nguồn → chạy ingest ID mới → mở report/metrics → chỉ phim chưa chấm; có kiểm tra trước demo và đường dùng evidence nếu live lỗi. Viết `qa.md` cho ít nhất 8 câu: vì sao hai DB, vì sao Spark, local có gì giới hạn, seed so với ingest, NULL, duplicate/orphan, số lượng so với nội dung, cách tái lập.
- [x] Export slides ra PDF/ảnh để kiểm **toàn bộ slide**; sửa chữ tràn, màu, biểu đồ và nguồn. Đọc lại PPTX/notes, đối chiếu các con số với accepted run. Chạy thử lệnh demo trong namespace demo riêng; không đụng output accepted run.
- [x] Commit `docs: add presentation speaker notes and tested demo`. **Đạt:** PPTX chỉnh sửa được, có notes, slide không lỗi bố cục, demo có bằng chứng chạy thật.

### Task 12 — Review cuối và đóng gói Git

**Files:** code/test cần sửa, `docs/implementation-log.md`, `docs/release-checklist.md`.

- [x] Reviewer độc lập đọc spec, diff, test logs, README và hồ sơ; tập trung Review Focus. Không cho reviewer thay đổi phạm vi. Phân loại finding; sửa lỗi correctness/security/blocker bằng test RED → GREEN và chạy lại suite.
- [x] Nếu code xử lý dữ liệu đổi, chạy lại accepted MovieLens và cập nhật evidence/report/slides tương ứng trước chốt. Không giữ số liệu từ code cũ sau khi sửa logic.
- [x] Rà `git status`, tracked files và secret patterns; chắc không chứa `.env`, raw data, volumes, venv, full outputs hoặc thông tin đăng nhập. Kiểm file DOCX/PDF/PPTX được tracked và kích thước phù hợp; tránh generated artifacts không cần thiết.
- [x] Ghi release checklist PASS/BLOCKED cho test, connectors, MovieLens, independent verifier, clean clone, DOCX/PDF/PPTX render, demo và Git hygiene. Ghi rõ việc chưa kiểm trên máy thành viên và placeholder hành chính còn thiếu.
- [x] Commit local phần cuối; báo đường dẫn artifact, commit, lệnh chạy, kết quả thật và giới hạn. Chuẩn bị hướng dẫn tạo private remote/push nhưng **chờ người dùng duyệt tên/visibility trước**. Không tự merge nhánh hay push khi chưa có yêu cầu.

## 3. Tiêu chí duyệt và Definition of Done

Người dùng duyệt plan này nghĩa là cho phép assistant tạo code/test/hồ sơ trong repository mới, build/pull image, chạy container và lưu dữ liệu/output thuộc project, commit local. Không bao gồm xóa dữ liệu không thuộc project, publish hoặc push remote.

- [x] Code đọc hai DB thật qua đúng connector, không đọc CSV thay nguồn.
- [x] Fixture, negative tests và E2E đạt; nội dung được đối chiếu, không chỉ đếm.
- [x] Có accepted MovieLens run, source manifest và reproduction evidence.
- [x] Có README chạy được, Word/PDF và PPTX tiếng Việt, notes/demo/Q&A.
- [x] Các hồ sơ dùng cùng accepted run và phân biệt rõ kỳ vọng/kết quả quan sát.
- [x] Git sạch secrets/dataset lớn, có lịch sử commit; remote chưa push nếu chưa duyệt.

Không có cam kết «xong sau sáu buổi» cho một người. Tiến độ báo theo task/evidence; nếu mạng, package hoặc quyền chặn thật thì ghi blocker, không thay bằng output mô phỏng.

## Tài liệu chính thức cần đối chiếu khi thực thi

- GroupLens MovieLens và README trong ZIP: https://grouplens.org/datasets/movielens/latest/
- Docker Compose: https://docs.docker.com/compose/
- Spark JDBC: https://spark.apache.org/docs/3.5.10/sql-data-sources-jdbc.html
- MongoDB Spark Connector: https://www.mongodb.com/docs/spark-connector/v10.x/
- MySQL Connector/J: https://dev.mysql.com/doc/connector-j/en/
