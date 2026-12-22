# Demo 6–8 phút — Spark ingestion qua HDFS

## Trước buổi trình bày

- Host cần Docker Compose v2 hoạt động. Dùng namespace đã seed `bda501-ml-hdfs-20261222`; không seed lại, không thay đổi DB trong lúc run/verify và không xóa volumes.
- Mỗi lần chạy phải chọn `run-id` chưa từng dùng. Lệnh dưới tạo ID theo UTC; kiểm tra nó chưa tồn tại nếu chạy lại trong cùng giây.
- Bản fallback đã được xác minh trước đó: accepted run `hdfs-accept-20261222-b` và repeat `hdfs-accept-20261222-c`, evidence ở `docs/evidence/`.
- Demo live mới nhất đã chạy và verify thành công với run `demo-live-20261222T072024Z`; verifier xác nhận 9.742 phim, 100.836 ratings, 18 phim chưa chấm. Evidence tại `docs/evidence/demo/` gắn với runtime package SHA-256 `479b17a8e7e1a46fb2d718fe03d98af6e36ae04dca623a09de1d9b6e5d4a7f12`.
- Nếu namespace không có trên host khác, dùng toàn bộ hướng dẫn setup first-time trong README với project name mới; demo bên dưới giả định nguồn đã seed và marker ready.

## 1. Mở hai nguồn và readiness (khoảng 1 phút)

```bash
PROJECT=bda501-ml-hdfs-20261222
./project.sh --project "$PROJECT" up
./project.sh --project "$PROJECT" status
./project.sh --project "$PROJECT" hdfs-status

LOCAL_UID=$(id -u) LOCAL_GID=$(id -g) docker compose --project-name "$PROJECT" run --rm --no-deps \
  -v "$PWD/scripts/inspect_sources.py:/workspace/inspect_sources.py:ro" \
  spark-job python /workspace/inspect_sources.py
```

Nói: MySQL giữ movies, MongoDB giữ ratings. Đây là hai hệ nguồn mô phỏng được seed từ MovieLens CSV. Lệnh inspect dùng read-only accounts, chỉ in dữ liệu đã chọn và không in URI/password. HDFS phải báo một DataNode live; đây là HDFS single-node, không phải cluster HA.

## 2. Chạy ingestion và verifier độc lập (khoảng 2 phút)

```bash
RUN_ID="demo-live-$(date -u +%Y%m%dT%H%M%SZ)"
./project.sh --project "$PROJECT" run --dataset movielens --run-id "$RUN_ID"
./project.sh --project "$PROJECT" verify --run-id "$RUN_ID"
```

Nói: Spark đọc MySQL/MongoDB; CSV không được mount vào Spark ingest. Job ghi hai snapshot Parquet lên HDFS, đọc lại chúng trước transform, rồi ghi report canonical lên HDFS và đọc lại để kiểm. Verifier là tiến trình khác, dùng CSV nguồn để so toàn bộ giá trị với DB, HDFS snapshots, report và host export. Nếu run lỗi, giữ `failure.json` và không tái sử dụng ID.

## 3. Chỉ ra HDFS và report (khoảng 2 phút)

```bash
./project.sh --project "$PROJECT" hdfs-status
docker compose --project-name "$PROJECT" run --rm --no-deps hdfs-tools \
  hdfs dfs -ls -R "/bda501/movielens/runs/$RUN_ID"
```

Mở `outputs/$RUN_ID/metrics.json`, `verification.json` và `report/movies/part-*.csv`. Xác nhận 9.742 report rows, tổng 100.836 ratings, 610 users, 18 phim chưa chấm. Tìm `movie_id=1076`: `rating_count=0`, `avg_rating` để trống/NULL, không phải số 0. Snapshot path là `raw/movies/` và `raw/ratings/`; report canonical là `report/movies/` dưới cùng run directory HDFS. CSV trên host chỉ là export tiện dụng và phải byte-match canonical output đã kiểm.

Không sửa CSV trước khi verify; artifact giữ precision, chỉ làm tròn khi thuyết trình.

## 4. Kết luận và dừng (khoảng 1 phút)

Nêu: accepted runs b/c cùng manifest có report giá trị tương đương và cùng digest `b4c16b4f…cfbb78cef`; clone sạch cùng host đã chạy lại full flow. Tái lập dùng Docker build cache, chưa kiểm máy khác. Không gọi HDFS là HA, cluster chịu lỗi hoặc production; không đưa ra benchmark hiệu năng.

```bash
./project.sh --project "$PROJECT" down
```

`down` dừng containers nhưng giữ volumes. Không dùng `down -v` khi cần giữ DB/HDFS data và evidence.

## Khi live lỗi

Giữ run lỗi và mở `outputs/$RUN_ID/failure.json`; nói rõ run live thất bại. Không biến lỗi thành kết quả thành công và không xóa artifacts. Có thể chuyển sang evidence `docs/evidence/hdfs-accept-20261222-b/`, nói rõ đây là **accepted run đã chạy trước**, rồi mở verifier, metrics và canonical HDFS report của run đó. Không tái sử dụng run ID. Nếu Docker không hoạt động, dùng `docs/report/BaoCao.pdf` và `docs/slides/ThuyetTrinh.pdf` nhưng ghi rõ đây là artifacts đã build trước.

## Phân vai đề xuất

1. Bài toán và dữ liệu; 2. kiến trúc/connectors/HDFS; 3. validation và verifier; 4. demo kết quả/giới hạn. Nhóm tự gán người; tài liệu này không khẳng định lịch sử phân công.
