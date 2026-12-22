# Thiết kế: HDFS làm lớp trung gian cho Spark

**Trạng thái:** Được người dùng chốt ngày 2026-12-21; đây là thiết kế áp dụng cho plan HDFS.
**Phạm vi:** Bổ sung Hadoop HDFS vào dự án MovieLens Spark ingestion hiện có; không thay đổi mục tiêu batch, nguồn MySQL/MongoDB, quy tắc kiểm định dữ liệu hay phạm vi không ML/streaming/benchmark.

## Các phương án đã cân nhắc

- **A — HDFS làm đích output:** Spark đọc trực tiếp MySQL/MongoDB, xử lý rồi ghi snapshot/report lên HDFS. Ít thay đổi và ít I/O hơn, nhưng HDFS không nằm giữa bước ingest và transform.
- **B — HDFS làm lớp trung gian (được chọn):** Spark đọc hai DB, ghi snapshots Parquet lên HDFS, đọc lại snapshots để transform, ghi report canonical lên HDFS. Phức tạp hơn về lifecycle/read-back nhưng minh họa đúng vai trò HDFS trong dataflow.

Người dùng chọn B ngày 2026-12-21 nhằm đáp ứng yêu cầu học Hadoop/HDFS cùng Spark.

## Quyết định kiến trúc

Dùng image chính thức `ghcr.io/apache/hadoop:3.4.3@sha256:2913159244f766a2e4acf370c3cef7a5c0292989b0085e66bc870ba27d576b57` (đã pull/inspect trên `linux/amd64`; trong image xác nhận Hadoop 3.4.3, Java 11). Chọn 3.4.3 để tương thích với Hadoop đã có trên máy và pin theo digest; Spark client compatibility vẫn phải được chứng minh ở Task 3. Không dùng hay sửa cụm Hadoop/HDFS host hiện có dưới tài khoản `hdoop`; không mount thư mục dữ liệu host vào container HDFS.

Lý do: Spark hiện chạy trong container. Compose service discovery giúp Spark truy cập NameNode và DataNode bằng địa chỉ nội bộ ổn định; đồng thời cô lập volume và lifecycle khỏi cụm Hadoop khác. Không publish cổng HDFS ra host trừ khi một nhu cầu demo cụ thể được xác nhận.

## Luồng xử lý

```text
MySQL movies ─┐
              ├─> Spark đọc/validate ─> HDFS raw snapshots (Parquet)
MongoDB ratings┘                           │
                                          └─> Spark đọc lại snapshots
                                              ─> aggregate + LEFT JOIN
                                              ─> HDFS report CSV (4 cột theo contract)
                                              ─> read-back verification
                                              ─> copy report tiện dụng về host
```

HDFS là nơi lưu canonical cho snapshots trung gian và report của mỗi run. Phần xử lý/tổng hợp bắt buộc đọc snapshots từ HDFS, không tiếp tục dùng DataFrame vừa đọc từ database làm đầu vào transform. Giữ report export trên host để tương thích cách dùng hiện tại; chỉ copy sau khi HDFS report đã được đọc lại, và verifier phải kiểm HDFS canonical trước rồi xác nhận bản host nhất quán. Bản host không phải bằng chứng duy nhất HDFS đã hoạt động.

Đường dẫn canonical: `/bda501/<dataset>/runs/<run-id>/raw/movies/`, `raw/ratings/`, `report/movies/`. Hai raw paths là Parquet; report là CSV UTF-8 có header bốn cột `movie_id,title,rating_count,avg_rating`, avg rỗng biểu thị NULL. Trên host, `outputs/<run-id>/` giữ state/failure/metrics/schema/audit/verification JSON và bản report export dưới `report/movies/`, copy từ report HDFS sau khi HDFS read-back thành công. Không lưu raw snapshots local làm bản chuẩn. Không partition dữ liệu nhỏ tùy tiện.

## Run lifecycle và tính đúng đắn

- `run-id` không được tái sử dụng; kiểm tra cả workspace local lẫn HDFS trước khi bắt đầu.
- Ghi snapshots xong phải mở lại từ HDFS, kiểm schema, counts và invariants; sau đó mới transform từ hai snapshots này.
- Ghi report lên HDFS, đọc lại và đối chiếu nội dung trước khi ghi success state/metrics. Failure phải có trạng thái lỗi, exit code khác 0, không có success marker.
- Không tuyên bố giao dịch nguyên tử giữa MySQL, MongoDB và HDFS. Kiểm readiness của hai nguồn như hiện có; ghi rõ hai nguồn không phải một cross-database snapshot đồng thời.
- Không tự xóa HDFS paths/volume khi run lỗi hoặc khi chạy `down`; dọn dữ liệu chỉ bằng thao tác project-scoped và có mô tả rõ.
- Verifier độc lập hiện đối chiếu CSV/DB/output: mở rộng để đọc canonical output trên HDFS và xác minh nội dung, đồng thời giữ độc lập với transform Spark. Không làm yếu kiểm tra type/value hoặc các regression gate đã có.

## Hạ tầng và cấu hình

Compose quản lý các service HDFS, `spark-job`, MySQL, MongoDB trong namespace riêng. Health/readiness gate phải xác nhận NameNode sẵn sàng và DataNode đã đăng ký trước job. Spark image phải có Hadoop client/config tương thích; cấu hình HDFS được truyền rõ ràng, không dựa vào default hostname/port. Credentials hiện có tiếp tục không in log; không đưa credentials hoặc dữ liệu nguồn vào image/Git.

HDFS không có HA hoặc replication fault tolerance trong mô hình single-node; đây là demo học tập, không production. Chỉ dùng HDFS single-node để đáp ứng vai trò Hadoop/HDFS thật trong dataflow, không mô tả như cluster phân tán chịu lỗi.

## Kiểm thử và bằng chứng bắt buộc

1. Unit tests cho HDFS URI/path, cấu hình, run-id và lifecycle.
2. Integration test bằng HDFS Compose riêng: ghi rồi đọc lại cả hai Parquet snapshots; đối chiếu toàn fixture (3 movies, 3 ratings) và report có phim không rating.
3. Test HDFS unavailable/not-ready, permission denied, snapshot thiếu/sai schema, report write/read failure, duplicate run-id; mọi trường hợp lỗi phải fail closed, không tạo success metrics, không sửa run thành công trước.
4. End-to-end fixture chạy qua DB → HDFS snapshots → read-back → Spark transforms → HDFS report → independent verifier.
5. Accepted MovieLens run mới, run lặp độc lập, verifier và tái lập từ namespace sạch; ghi version/digest Hadoop image, Spark/Hadoop client, HDFS paths, counts và kiểm tra thực tế.
6. Cập nhật README, reproducibility/demo, project spec, report, slides, release gates và evidence; rebuild/render/đọc lại tài liệu sau khi có accepted evidence mới.

## Ngoài phạm vi

Không triển khai YARN, streaming, ML/recommendation, benchmark hiệu năng, multi-node/HA, giao dịch phân tán, hoặc thay đổi schema nghiệp vụ. Không đụng cụm Hadoop host hiện có. Không push/publish trong giai đoạn lập kế hoạch; khi đến release chỉ dùng quyền xuất bản đã được người dùng cấp và xác minh trạng thái remote thật.
