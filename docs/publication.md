# Phạm vi công khai trên GitHub

Người dùng đã yêu cầu tạo repository **public** và push dự án sau khi bổ sung giảng viên **PGS.TS. Phan Duy Hùng**.

Repository đích: `Lucyfer7566/movielens-spark-ingestion`. Nhánh phát hành trên remote: `main`. Nhánh làm việc local được giữ nguyên, không cần sửa lịch sử runtime để đặt lại tên nhánh.

## Nội dung giữ lại

- Mã nguồn, Docker/Compose/wrapper, requirements và tests/fixture nhỏ.
- Báo cáo Word/PDF, slide PowerPoint/PDF, dữ liệu nhóm/giảng viên và các builders để tạo lại.
- Tài liệu sử dụng/demo, nguồn tham khảo, quyết định thiết kế và evidence nhỏ phục vụ kiểm chứng.
- Lịch sử Git được giữ để các runtime revisions trong evidence còn truy được. Evidence cũ được giữ với tính chất lịch sử; chỉ `accepted-run.json` chọn đợt nghiệm thu hiện tại, không coi các run cũ đã bị supersede là release mới.

## Nội dung không công khai

- `.env`/credentials/khóa riêng và cấu hình máy cục bộ.
- ZIP/CSV MovieLens gốc, live manifest/download cache, DB volumes, Parquet và report CSV hàng loạt trong `outputs/`.
- Venv, Python caches, editor files, `.superpowers/` (render PNG, LibreOffice profile và scratch nội bộ).

Không xóa dữ liệu local để công khai; `.gitignore` ngăn các mục trên vào Git. CSV nhỏ trong `tests/fixtures/` là fixture kiểm thử cần cho test, không phải toàn bộ dataset.

## Kiểm trước và sau push

- `python3 scripts/check_publication.py`: kiểm mọi blob reachable từ HEAD qua lịch sử, mọi file tracked hiện tại, các Office ZIP members, exact local password values và một số định dạng secret phổ biến. Chỉ ghi tên file/object/rule nếu phát hiện; không in secret. Đây không phải chứng nhận phát hiện mọi loại secret.
- `python3 scripts/check_hygiene.py`: kiểm file tracked và ignored/sensitive path theo phạm vi scanner.
- Document readback, kiểm bìa sau render, document regressions và `scripts/verify_release.py` phải đạt trước commit/push.
- Sau push phải đọc lại GitHub visibility, default branch, commit SHA và file nhóm/giảng viên; không xem lệnh push exit0 là đủ bằng chứng.

Tình trạng remote thực tế được kiểm qua GitHub sau khi thực hiện push. Dữ liệu/phần dẫn xuất MovieLens trong hồ sơ/evidence giữ điều kiện GroupLens đã nêu trong README và manifest evidence; không đưa raw dataset lên repo.
