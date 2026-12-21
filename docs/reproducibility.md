# Tái lập đã kiểm chứng

Clone sạch local từ commit `5ab5e14`, không dùng lại `.env`, dataset, DB volumes hoặc outputs của project chính. Thực hiện đúng chuỗi README: init → build → up → download → profile → seed MovieLens → run `repro-01` → verify → down. Namespace thành công: `bda501-repro-final`; `bda501-repro` của lần thất bại được dừng và giữ volumes để không xóa âm thầm.

**Quan sát:** 9.742 report rows, 100.836 ratings, 18 phim chưa chấm. So với accepted `movielens-final-01` theo khóa: title/count exact; avg abs_tol=1e-9; NULL giữ nguyên. Host tạo và xóa file probe trong output thành công. Verifier so toàn bộ CSV–DB–Parquet và report. Không tải connector JAR lúc ingest.

Docker build cache được tái sử dụng. Đây không phải build không cache, không phải kiểm trên máy khác hoặc Windows/macOS. Containers namespace repro đã dừng; volumes được giữ nguyên, không đụng dữ liệu MovieLens chính. Đường dẫn clone, commit và log thật ở `docs/evidence/reproducibility.json` / `.log`.

Phát hiện và sửa từ lần clone đầu: manifest generated đã được commit nên downloader từ chối ghi đè dù raw CSV chưa tồn tại. Bản sửa chỉ bỏ live manifest khỏi Git; downloader vẫn từ chối ghi đè. Provenance tham chiếu vẫn ở `docs/evidence/movielens-final-01/source.json`. Không sửa clone để ép test qua; commit sửa project chính trước khi tạo clone mới.

Để kiểm lại, chạy `REPRO_PROJECT=bda501-repro3 python3 scripts/reproduce.py` trên host và dùng namespace chưa tồn tại. Script từ chối dùng project đã có volumes. Kết quả từ script cập nhật evidence bằng dữ liệu thực, không giả lập.
Lần tái lập cuối chạy sau fix pass review: clone commit `5ab5e1490b8238e2d527b464086ef6bc3f26f2a0`, chứa code xử lý dữ liệu `2297131`; tải mới, seed mới, run/verify lại và so toàn bộ report với accepted mới. Lần thành công cũ trước review chỉ là lịch sử, không dùng thay bằng chứng final.
