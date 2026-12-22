# Release checklist — HDFS intermediate architecture

## Trạng thái

Local release candidate trên branch `feat/movielens-ingestion`; fresh fixture acceptance, hygiene và publication scans đã đạt; independent post-fix review và release verifier còn pending; local commit còn pending. Chưa merge, push hoặc publish. Rubric/mẫu bìa chính thức chưa được cung cấp.

## Gate và evidence

| Gate | Kết quả hiện có | Evidence |
|---|---|---|
| Hai connector đọc database thật; Spark ghi và đọc lại Parquet snapshots qua HDFS | PASS — MySQL movies, MongoDB ratings; HDFS là lớp trung gian canonical | `docs/evidence/hdfs-accept-20261222-b/`, `...-c/` |
| Accepted run và repeat | PASS — `hdfs-accept-20261222-b`, `hdfs-accept-20261222-c`; mỗi run 9.742 phim, 100.836 ratings, 610 users, 18 phim unrated | `docs/evidence/accepted-run.json`, các thư mục run nói trên |
| Đối chiếu report giữa hai lần chạy | PASS — mọi key/title/count/value được kiểm; hai report byte-identical, SHA-256 `b4c16b4f923981e6ccb4ed63f8110caad3cc27db141daf11337ac55cfbb78cef`; movie 1076 có count 0 và average NULL | accepted-run evidence |
| Runtime provenance | PASS — logic commit `44102b53c760f6ba19198eda0f55eb6a747ec4a7`; Spark 3.5.10, Hadoop client 3.3.4; Hadoop server 3.4.3 image pin theo digest | run metrics/verification và fixture image evidence |
| Fresh fixture acceptance | PASS — 165 unit, 8 integration + 1 skipped, 4 E2E; cả sáu negative case đều kiểm exit/type/stage; có cause evidence, gồm DataNode 0/1 minReplication; HDFS sentinel còn sau down/up | `docs/evidence/fixture/` |
| Live demo | PASS — `demo-live-20261222T072024Z`, verifier đọc lại 9.742 phim và so sánh CSV–MySQL–MongoDB–HDFS Parquet | `docs/evidence/demo/` |
| Clone sạch cùng host | PASS — namespace `bda501-repro-hdfs-20261222-01`, run `repro-01`, so 9.742 report rows; Docker build cache được tái sử dụng, volumes giữ và containers dừng | `docs/evidence/reproducibility.json`/`.log` |
| Report DOCX/PDF | PASS theo programmatic gate — 10 chương, 32 trang, 6 hình, 13 bảng, 12 tài liệu tham khảo; bảng được so theo ma trận ô | `docs/evidence/academic-revision/documents.json` |
| Slides PPTX/PDF | PASS theo programmatic gate — 20 slide, 9 bảng editable, 4 chart editable; notes truy được về report | cùng evidence documents |
| Visual review | PASS — 32/32 trang report và 20/20 slide đã xem; artifact hashes được ghi trong visual-review JSON; không còn issue chưa xử lý | `docs/evidence/academic-revision/visual-review.json` |
| README cho người dùng lần đầu | PASS — đã đối chiếu thứ tự/lệnh prerequisite→setup→build/up→download/profile/seed→run/verify→inspect→down/restart với `project.sh` và log tái lập từ clone sạch thành công; có outputs, Compose volumes, credentials, giới hạn HDFS single-node và ranh giới nguồn/dữ liệu | `README.md`, `docs/evidence/reproducibility.log` |
| Hygiene / release gate | Pending — final verification required | `scripts/check_hygiene.py`, `scripts/check_publication.py`, `scripts/verify_release.py` |
| Independent whole-branch review | Pending — fresh post-fix review required | `docs/evidence/review-status.json` |

## Quyết định và giới hạn phạm vi

- Canonical HDFS root: `hdfs://namenode:9000/bda501/movielens/runs/<run-id>/`; snapshots `raw/movies/`, `raw/ratings/`; canonical report `report/movies/`.
- Compose HDFS là single-node cho đồ án, `dfs.replication=1`; không có HA/failover, cluster fault tolerance hay production guarantee.
- Hai database được seed từ MovieLens CSV; CSV không thay database làm đầu vào Spark ingestion. Verifier đọc toàn bộ nguồn để đối chiếu, phù hợp dataset nhỏ.
- Hai run accepted/repeat byte-identical là kết quả quan sát được cho manifest/runtime cụ thể, không phải benchmark hoặc đảm bảo tổng quát.
- Reproduction chỉ xác nhận cùng Linux host; Docker layer cache được dùng lại. Chưa kiểm thử Windows/macOS hay máy thành viên khác.
- Không có transaction/snapshot consistency xuyên MySQL, MongoDB và HDFS; giả định nguồn không đổi trong lúc run. Rubric/mẫu bìa cần đối chiếu riêng khi được cung cấp.

## Sau khi tất cả gate xanh

`verify_release.py` sẽ ghi `docs/evidence/release-summary.json`. Branch hiện được giữ cục bộ; merge, push hoặc publish chỉ thực hiện theo lựa chọn tích hợp rõ ràng sau khi hoàn tất review và gate.
