# Plan triển khai — HDFS trung gian cho MovieLens Spark

> **Cho agent thực thi:** dùng `superpowers:executing-plans` khi bắt đầu triển khai; thực hiện từng task, cập nhật checkbox và lưu output kiểm thử/evidence. Đây là kế hoạch, không phải xác nhận các thay đổi đã được làm.

**Mục tiêu:** Nâng cấp dự án hiện có để Hadoop/HDFS là thành phần runtime thực sự: Spark đọc MySQL/MongoDB, ghi snapshots Parquet lên HDFS, đọc lại snapshots đó để tổng hợp, ghi report lên HDFS và verifier độc lập kiểm tra dữ liệu.

**Thiết kế:** `docs/superpowers/specs/2026-12-21-hdfs-intermediate-design.md`. Compose quản lý HDFS cô lập trong cùng network với Spark; không dùng cụm Hadoop host hiện có. HDFS snapshots và report là canonical; run metadata/evidence không chứa secret. Giữ batch, MySQL movies, MongoDB ratings, Spark local mode; không thêm YARN, ML, streaming hoặc benchmark.

**Repository:** `/home/ducna/projects/movielens-spark-ingestion/`. Branch hiện tại theo lần kiểm tra: `feat/movielens-ingestion`; working tree sạch trước khi viết plan. Không được giả định các acceptance/evidence cũ chứng minh HDFS mới.

**Output contract:** HDFS canonical path `/bda501/<dataset>/runs/<run-id>/`; snapshots `raw/movies/` và `raw/ratings/` là Parquet, report `report/movies/` là CSV UTF-8 bốn cột. Host `outputs/<run-id>/` lưu lifecycle/evidence JSON và report copy-out; không lưu raw snapshots local làm dữ liệu chuẩn. `down` giữ Compose volumes.

## Ràng buộc chung

1. Chỉ chỉnh sửa trong repository dự án; không can thiệp `/home/hdoop`, HDFS host, project khác hoặc volume không thuộc Compose project.
2. Trước khi sửa, kiểm `git status`, HEAD và remote; giữ nguyên mọi thay đổi người dùng nếu xuất hiện.
3. Không commit credentials, `.env`, dataset/ZIP, DB/HDFS volumes, venv hoặc output lớn. Không log secrets.
4. Giữ readiness marker/seed semantics, verifier độc lập, kiểm tra schema/type/value, duplicate/orphan, `run-id` không tái sử dụng; không làm yếu regression test.
5. HDFS service/image/dependencies phải pin phiên bản/digest theo cách hiện hành; xác minh tương thích thật, không dùng `latest` và không tuyên bố tương thích chưa kiểm tra.
6. Fixture/integration chạy trong Compose namespace riêng; tuyệt đối không reset/xóa dữ liệu namespace MovieLens hay host Hadoop.
7. Sau mỗi thay đổi logic, chạy test liên quan; trước khi chốt chạy full acceptance, accepted MovieLens run mới, reproduction và document gates từ evidence mới.
8. Không tuyên bố làm xong khi chưa chạy thật. Bất kỳ blocker mạng/package/permissions nào phải ghi nguyên nhân và kết quả quan sát.

## Review focus

- Docker service-name/NameNode/DataNode advertised hostnames phải truy cập được từ Spark executors/container, không chỉ NameNode HTTP UI.
- `spark-job` có thể ghi HDFS nhưng thiếu quyền đọc hoặc ngược lại; mọi quyền phải test thật.
- Job vô tình transform DataFrame DB trực tiếp thay vì đọc lại snapshot; chứng minh bằng cấu trúc pipeline/test và quan sát HDFS.
- Snapshot một nguồn thành công, nguồn kia thất bại; run lỗi không có report/success marker giả.
- HDFS run path trùng, path traversal, stale output, partial writes hoặc `down` xóa persistent data ngoài ý định.
- Verifier kiểm đúng HDFS canonical và values, không chỉ local export/counts.
- HDFS single-node không phải HA/cluster fault tolerant; tài liệu phải nói đúng giới hạn.
- Báo cáo/slides cũ còn nói HDFS ngoài phạm vi hoặc số liệu gắn runtime cũ.

## Tasks (đúng thứ tự)

### Task 1 — Rà soát baseline và chốt hợp đồng HDFS

**Files:** `docs/specs/project-spec.md`, thiết kế này, `docs/implementation-log.md` nếu phù hợp.

- [x] Kiểm branch/HEAD/status, đọc pipeline/config/verifier/compose/scripts/README/tests hiện tại và tìm mọi nội dung nói HDFS/YARN ngoài phạm vi; report/slides và README cũ được đưa vào Task 7 để cập nhật sau accepted run.
- [x] Cập nhật project spec bằng amendment ngày 2026-12-21: HDFS bắt buộc, hướng B; ghi rõ amendment thay câu cũ trái với quyết định mới.
- [x] Chốt đường dẫn `/bda501/<dataset>/runs/<run-id>/`, snapshots Parquet, report CSV UTF-8, reservation HDFS, host lifecycle JSON/report copy-out, không copy raw snapshots ra host và `down` giữ volumes; phân biệt canonical với export tiện dụng.
- [x] Ghi rủi ro: Compose HDFS single-node không HA/production; pin image/digest, xác minh Hadoop client compatibility và DataNode endpoint trong Tasks 2–3; chưa sửa pipeline.
- [x] `git diff --check` và các assertion hợp đồng HDFS đạt; yêu cầu batch/schema/seed/security còn hiệu lực, chỉ phần “HDFS/YARN ngoài phạm vi” được override.

**Đạt khi:** spec và plan không còn mâu thuẫn về việc HDFS ngoài phạm vi; output contract đủ để code/test nhất quán.

### Task 2 — Tích hợp HDFS Compose cô lập

**Files:** `compose.yaml`, file cấu hình HDFS mới trong `docker/`, `.env.example`, `.gitignore`, `project.sh`, tests orchestration.

- [x] Chọn/pin image Apache `ghcr.io/apache/hadoop:3.4.3@sha256:2913159244f766a2e4acf370c3cef7a5c0292989b0085e66bc870ba27d576b57`; pull/inspect xác nhận `linux/amd64`, Hadoop 3.4.3, Java 11; Spark-client compat còn ở Task 3.
- [x] Thêm NameNode/DataNode, network healthchecks, HDFS-init chown named volumes theo UID/GID của image; Compose volumes project-scoped; không mount host HDFS paths, không khai báo ports.
- [x] Thêm `hdfs-status` (dfsadmin report) và `hdfs-smoke` (mkdir/put/cat/assert/remove); không log secrets.
- [x] `down` dùng `docker compose down` không `-v`; ghi/đọc sentinel qua `down/up` xác nhận HDFS volumes giữ data. Không thêm lệnh xóa volume.
- [x] `docker compose config --quiet`, `bash -n project.sh`, namespace `bda501-hdfs-t2` start healthy; DataNode registered; HDFS write/read smoke đạt; inspect volumes xác nhận Compose label đúng namespace.

**Đạt khi:** HDFS sẵn sàng qua Compose, storage bền qua restart, không liên quan tới host Hadoop.

### Task 3 — Làm Spark container kết nối HDFS

**Files:** `Dockerfile`, `docker/pom.xml` hoặc cấu hình dependency hiện hữu, `compose.yaml`, `src/movielens_ingest/config.py`, tests cấu hình.

- [x] Xác định Hadoop client version Spark runtime đang mang theo; chọn HDFS client/config tương thích bằng kiểm tra phiên bản và thử nghiệm thật.
- [x] Cấu hình `core-site.xml`/các properties cần thiết hoặc truyền Spark Hadoop settings tường minh; NameNode/DataNode endpoints phải dùng Compose DNS/advertised addresses.
- [x] Thêm unit test cho HDFS URI, run-id/path join, dataset/path isolation, config thiếu/sai và che thông tin nhạy cảm.
- [x] Thêm integration smoke từ `spark-job`: tạo Parquet nhỏ lên HDFS, đọc lại và assert values; xác nhận Spark job không cần mount local dataset.
- [x] Ghi dependency/image digest/version thật vào runtime provenance và bảo đảm job chạy offline với dependencies đã đóng gói theo quy ước hiện hành.

**Kết quả kiểm chứng:** PySpark 3.5.10 mang Hadoop client 3.3.4; Spark đọc/ghi Parquet thật tới Hadoop 3.4.3 bằng `hdfs://namenode:9000/...`, được kiểm tra cả trực tiếp từ `spark-job` và test integration. Unit 125 passed; HDFS Spark integration smoke 1 passed; Compose config và `bash -n project.sh` hợp lệ. Spark giữ default filesystem `file:///` để đường dẫn local của unit tests không bị gửi nhầm tới HDFS; mọi địa chỉ HDFS dùng URI đầy đủ.

**Đạt khi:** Spark container thực sự ghi/đọc HDFS bằng URI, không phải local filesystem giả.

### Task 4 — Đổi pipeline sang snapshots HDFS và read-back

**Files:** `src/movielens_ingest/{config,pipeline,storage}.py` (tạo module nếu hợp lý), `tests/unit/`, `tests/integration/test_ingest.py`.

- [x] Viết test RED cho duplicate HDFS run path, invalid path, HDFS unavailable, quyền ghi/đọc, lỗi ghi snapshot, snapshot schema/count sai, và không tạo success marker khi fail.
- [x] Reserve run an toàn cho local state và HDFS path; không ghi đè output cũ. Ghi rõ chưa có transaction xuyên MySQL/MongoDB/HDFS.
- [x] Đọc/validate hai DB như hiện tại; ghi movies và ratings thành Parquet dưới HDFS raw path riêng của run.
- [x] Bắt buộc đọc lại Parquet từ HDFS và kiểm schema/count/null/duplicate/orphan/invariants; chỉ DataFrames read-back mới được cấp cho transform.
- [x] Cập nhật state/failure handling: lỗi một giai đoạn ghi rõ path/stage, exit khác 0, không có success metrics; không xóa partial HDFS path tự động nếu điều đó che bằng chứng.
- [x] Integration fixture xác minh toàn bộ giá trị snapshots so với fixture độc lập và retry cùng run-id bị từ chối mà không sửa run đã thành công.

**Kết quả kiểm chứng:** unit suite 133 passed; Compose integration 6 passed, 1 skipped. Fixture 3 movies/3 ratings được đọc từ DB, ghi Parquet lên HDFS, đọc lại để kiểm tra toàn bộ giá trị; test retry HDFS cùng run-id với local output root mới bị từ chối, failure ghi đúng stage/path, metrics thành công cũ và HDFS snapshot vẫn nguyên. Tất cả các failure-injection test đều xác nhận không có success metrics; dữ liệu HDFS partial không bị xóa tự động.

**Đạt khi:** dataflow đã chạy thật qua MySQL/Mongo → HDFS snapshots → read-back; không thể pass nếu bypass HDFS.

### Task 5 — Ghi report canonical lên HDFS và verifier độc lập

**Files:** `src/movielens_ingest/{pipeline,transforms,verifier}.py`, `scripts/verify_run.py`, unit/integration/e2e tests.

- [x] Viết test RED cho report sai title/avg, phim không rating bị rơi, HDFS report thiếu/partial, HDFS read-back lỗi và local export không khớp.
- [x] Tổng hợp từ snapshot DataFrames đã đọc lại; ghi report format đã chốt lên HDFS, đọc lại từ HDFS trước khi success.
- [x] Mở rộng verifier Python độc lập để đọc canonical HDFS report, so sánh values (không chỉ counts) với nguồn CSV/profile/known sample và các invariants hiện hành.
- [x] Nếu giữ bản report tiện dụng trên host, tạo nó chỉ sau xác nhận HDFS report; verifier kiểm cả bản export lẫn HDFS canonical và liên kết hash/metadata.
- [x] Bảo toàn kiểm tra BSON/numeric-cast boundary, null và tolerances hiện có; không giảm độ bao phủ mẫu hay đổi expected values để làm test pass.
- [x] Chạy unit + integration + E2E fixture; test HDFS failure phải không làm thay đổi accepted run trước đó.

**Kết quả kiểm chứng:** fresh task-done run `./project.sh --project bda501-hdfs-t3 test --suite all` — unit 148 passed, Compose integration 6 passed/1 skipped, E2E fixture 4 passed. Integration ghi/đọc report canonical trên HDFS, sao chép chính xác report bytes sang host, và verifier độc lập so sánh đầy đủ values với CSV, MySQL/MongoDB cùng invariants; report 3 movies/3 ratings/1 unrated được xác nhận. Unit fault injection xác nhận report title/average sai, unrated bị rơi, HDFS report missing/partial/read lỗi và local export content/bytes sai đều fail closed; run được chấp nhận trước đó không đổi.

**Đạt khi:** HDFS là nơi chứa report chuẩn và verifier độc lập phát hiện sai nội dung trên HDFS.

### Task 6 — Orchestration, demo và acceptance trên dữ liệu thật

**Files:** `project.sh`, `scripts/acceptance.py`/scripts liên quan, `tests/e2e/`, `docs/evidence/`.

- [x] Cập nhật lệnh `init/build/up/status/run/verify/down` theo dependency order: DB và HDFS healthy trước job; không khởi động pipeline trước readiness.
- [x] Tạo fixture namespace HDFS riêng và negative tests cho NameNode/DataNode down, not-ready, permission fail, stale path; xác minh mọi failure exit status/log/state.
- [x] Chạy full suite, security/secret scan, HDFS smoke, fixture E2E; lưu logs sanitized, Compose/image/version provenance, test summary.
- [x] Chạy seed và pipeline MovieLens thật trong project namespace mới; xác minh raw snapshots và report tồn tại trên HDFS, đọc lại được, 9,742 phim/100,836 ratings/18 phim không rating chỉ ghi nếu runtime quan sát xác nhận.
- [x] Chạy run thứ hai với dữ liệu nguồn bất biến và verify nội dung; tạo accepted-run evidence mới gắn commit/package/image identities.
- [x] Kiểm tra restart HDFS giữ được dữ liệu đúng theo volume và `down` không xóa data; không giả định clone sạch nếu cache/volume được tái sử dụng.

**Đạt khi:** toàn acceptance chạy trên HDFS thật với evidence có thể truy nguyên.

### Task 7 — Cập nhật tài liệu học thuật và tái lập

**Files:** `README.md`, `docs/reproducibility.md`, `docs/demo/*`, `docs/report/*`, `docs/slides/*`, builders/verifiers, `docs/evidence/`.

- [x] Cập nhật lệnh chạy từ đầu: build/up HDFS, readiness, seed, run, HDFS path inspect, verify, stop/restart; ghi rõ Compose HDFS không phải host cluster và giới hạn single-node.
- [x] Sửa project spec/report template/README/plan liên quan không còn mô tả HDFS ngoài scope; mô tả đúng snapshots → read-back → transform → report.
- [x] Cập nhật report và slide từ accepted evidence mới, sơ đồ kiến trúc, bảng phiên bản, kết quả fixture/real run và giới hạn; không giữ số liệu runtime cũ không tương thích.
- [x] Rebuild DOCX/PDF/PPTX/PDF slides; chạy document validators, đọc lại nội dung và số liệu, render mọi trang/slide và review trực quan mới; cập nhật artifact hashes/visual-review.
- [x] Thử tái lập bằng clone/namespace/volumes mới thuộc project; ghi chính xác những gì được cache, không gọi một namespace sạch trên cùng host là kiểm tra nhiều máy.

**Kết quả kiểm chứng:** README first-time flow được đối chiếu với `project.sh` và các lệnh thực tế trong `docs/evidence/reproducibility.log` (init → build → up → download → profile → seed → run → verify → down). Demo live mới `demo-live-20261222T072024Z` pass độc lập. Reproduction cùng host so 9.742 rows. DOCX/PDF/PPTX/PDF slides đã rebuild và semantic/readback gates pass; visual review phủ 32 trang report/20 slide, gắn SHA hiện hành, không còn unresolved issue.

**Đạt khi:** tài liệu chạy được và phản ánh đúng kiến trúc/evidence mới; không stale artifacts.

### Task 8 — Review cuối, Git hygiene và release status

**Files:** `docs/release-checklist.md`, `docs/release-summary.json`, evidence và tất cả thay đổi.

- [ ] Reviewer độc lập kiểm spec → code → tests → accepted run → README/report/slides; phân loại/sửa blockers và chạy lại test bị ảnh hưởng.
- [ ] Chạy lại publication/secret scan, `git diff --check`, release/document validators; rà staged/tracked files, HDFS volumes, raw data, `.env` và generated outputs.
- [ ] Ghi release summary mới; không tái dùng acceptance cũ như bằng chứng HDFS. Nêu rõ pass/fail/blocked, giới hạn single-node, host scope và mọi bước chưa chạy.
- [ ] Commit local theo mốc sau khi diff được rà. Việc push chỉ thực hiện sau khi release gates đạt và xác minh remote/account/visibility, theo quyền public publication người dùng đã cấp trước đó; đọc lại remote sau push trước khi báo thành công.

**Đạt khi:** code/test/evidence/docs đồng bộ, secrets/data ngoài Git, publication status được xác minh thực tế.

## Definition of Done

- Spark thực sự ghi hai snapshots Parquet lên HDFS, đọc snapshots từ HDFS làm đầu vào transform, ghi report lên HDFS và verifier độc lập đọc/kiểm canonical report.
- Compose HDFS cô lập, có readiness, persistent project-scoped storage; không tác động HDFS host hoặc project khác.
- Fixture, failure modes, full tests, accepted MovieLens run, HDFS read-back, independent verification và reproduction đều có output thật đã lưu.
- README/demo/report/slides/evidence được refresh từ run mới; validators và render review mới đạt.
- Release summary nêu chính xác những gì đã xác minh và giới hạn; không push khi acceptance hoặc publication checks còn blocked.

**Trạng thái thực hiện:** Task 1–7 đã hoàn tất theo SDD ledger. Task 8 còn release verification, hygiene/publication scan, independent whole-branch review và cập nhật trạng thái local; chưa merge hoặc push.
