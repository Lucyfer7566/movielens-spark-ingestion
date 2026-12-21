# Demo 6–8 phút

## Trước buổi trình bày

- Docker hoạt động; kiểm `./project.sh --project bda501-demo status` sau `up`.
- Không sửa DB trong khi run/verify. Nguồn phải có marker ready và checksum cùng bộ MovieLens.
- Lần chuẩn bị đầu: `./project.sh --project bda501-demo up` rồi `./project.sh --project bda501-demo seed --dataset movielens`. Chỉ seed một lần vào namespace trống; nếu đã seed thì bỏ qua seed. Không seed lại để “refresh” và không xóa volume MovieLens.
- Chọn run ID mới chưa có trong outputs. `demo-final-01` là lần đã diễn tập; buổi live dùng `demo-live-01` hoặc ID khác chưa dùng.
- Có sẵn báo cáo, slides PDF và `docs/evidence/movielens-final-01/` để trình bày nếu live lỗi.

## 1. Cho xem hai nguồn (1 phút)

```bash
./project.sh --project bda501-demo up
LOCAL_UID=$(id -u) LOCAL_GID=$(id -g) docker compose --project-name bda501-demo run --rm --no-deps \
  -v "$PWD/scripts/inspect_sources.py:/workspace/inspect_sources.py:ro" \
  spark-job python /workspace/inspect_sources.py
```

Nói rõ MySQL movies và Mongo ratings là hệ nguồn mô phỏng; lệnh sử dụng read-only accounts và in counts/rows thật, không in URI/password.

## 2. Chạy ingestion (1–2 phút)

```bash
./project.sh --project bda501-demo run --dataset movielens --run-id demo-live-01
./project.sh --project bda501-demo verify --run-id demo-live-01
```

Giải thích hai connector và hai snapshot; ingest container không có CSV mount. Verifier riêng được mount CSV để đối chiếu, không phải nguồn nghiệp vụ thay thế.

## 3. Mở kết quả (2 phút)

Mở `outputs/demo-live-01/metrics.json`, `verification.json`, rồi CSV trong `report/movies/part-*.csv` bằng LibreOffice hoặc trình soạn thảo. Kiểm 9.742 report rows, tổng 100.836 ratings, 610 users, 18 phim chưa chấm. Tìm movie_id 1076: rating_count 0 và avg_rating trống/NULL, không phải 0. Để coi Parquet, dùng Spark trong image, không đòi host cài PySpark.

Không chỉnh CSV để đẹp hơn trước khi verify. Trình bày điểm trung bình có thể làm tròn nhưng artifact lưu số đầy đủ.

## 4. Kết luận và dừng (1 phút)

Nêu kiểm bất biến và so toàn giá trị; clone sạch trên cùng host đã đạt, Docker cache được tái sử dụng. Không gọi là cluster hoặc benchmark. Dừng bằng `./project.sh --project bda501-demo down`; giữ volume cho lần trình bày sau.

## Khi live lỗi

Giữ run lỗi và mở `failure.json`; không nói run đã thành công. Nếu cần tiếp tục, trình bày artifact của run chuẩn `movielens-final-01`, nói rõ đó là **evidence đã chạy trước**. Dùng run ID mới sau khi sửa lỗi, không xóa/ghi đè run chuẩn. Nếu Docker không hoạt động, mở BaoCao.pdf và ThuyetTrinh.pdf; không tạo output giả.

## Phân vai đề xuất

1. Mục tiêu và dữ liệu; 2. kiến trúc/connectors; 3. kiểm thử; 4. demo/kết quả. Nhóm tự gán người, không coi đây là xác nhận ai đã làm phần nào.
