# Tái lập đã kiểm chứng

Ngày 22-12-2026, chạy `scripts/reproduce.py` trên cùng host Linux bằng clone cục bộ mới của commit `44102b53c760f6ba19198eda0f55eb6a747ec4a7`. Namespace Compose là `bda501-repro-hdfs-20261222-01`, run ID `repro-01`. Script tạo `.env` mới, tải lại dataset, tạo DB/HDFS volumes mới, chạy `run` rồi `verify`, so report với run được chấp nhận và cuối cùng dừng containers. Namespace được chọn mới; script từ chối dùng project đã có volumes và không xóa volumes cũ.

## Kết quả quan sát

- Profile và verifier báo 9.742 phim, 100.836 ratings, 610 users, 18 phim chưa chấm; không có rating mồ côi.
- Dataset download có manifest SHA-256 `696d65a3dfceac7c45750ad32df2c259311949efec81f0f144fdfb91ebc9e436`, trùng accepted run.
- Run `repro-01` thành công. Snapshot movies/ratings là Parquet dưới `hdfs://namenode:9000/bda501/movielens/runs/repro-01/raw/`; report canonical ở `.../report/movies`.
- Verifier độc lập trả `status=passed`, kiểm 9.742 dòng report, 100.836 ratings và 18 phim chưa chấm; giá trị CSV–MySQL–MongoDB–HDFS Parquet được so sánh đầy đủ. Movie 1076 giữ `rating_count=0` và `avg_rating=null`.
- Script so report đầy đủ theo `movie_id`: title và rating_count phải khớp chính xác; avg phải cùng rỗng hoặc khớp với `abs_tol=1e-9`, `rel_tol=0`. Có 9.742 khóa được so.
- HDFS canonical report trong verifier có SHA-256 `b4c16b4f923981e6ccb4ed63f8110caad3cc27db141daf11337ac55cfbb78cef`, trùng digest của accepted runs b/c. Phép so sánh tái lập vẫn là so theo giá trị, không đòi byte-identical giữa các lần ghi.
- Ghi/xóa file probe trên output host thành công. Không tải connector JAR trong lúc ingest.
- Runtime gắn với code revision `44102b53c760f6ba19198eda0f55eb6a747ec4a7`; package hash quan sát được khớp package hash đã ghi. Runtime dùng Spark `3.5.10`, Hadoop client `3.3.4`, HDFS server Hadoop `3.4.3` pin theo digest.

## Phạm vi kết luận

Đây là tái lập từ clone sạch **cùng Linux host**, với secrets, dataset download, DB/HDFS volumes và outputs mới. Docker build layer cache đã được tái sử dụng; kết quả không đại diện cho build không cache. Không phải kiểm trên Windows/macOS, máy thành viên khác, cluster nhiều node, HA hay môi trường production. Build được kiểm trên host này, không bảo đảm các gói hệ thống bên ngoài sẽ tái tạo từng byte trong tương lai.

Containers của namespace reproduction đã được dừng; named volumes vẫn được giữ để bảo toàn bằng chứng. Run và HDFS report vẫn thuộc namespace reproduction riêng, không ảnh hưởng project MovieLens đã có.

## Tái chạy

Từ host, dùng tên project chưa từng có volumes:

```bash
REPRO_PROJECT=bda501-repro-unique-01 python3 scripts/reproduce.py
```

Thay tên ví dụ bằng một tên mới cho lần khác. Script từ chối chạy nếu namespace đã có volumes; nó không dọn dẹp namespace cũ thay người dùng. Kết quả ghi vào `docs/evidence/reproducibility.json` và `.log` bằng output thực; log có thể lớn.

Các kiểm tra trước HDFS hoặc trước fix review là lịch sử, không thay thế kết quả mới trong evidence hiện tại. Provenance nguồn trước đó được giữ dưới các thư mục evidence riêng và không sửa ngược để trông như runtime mới.
