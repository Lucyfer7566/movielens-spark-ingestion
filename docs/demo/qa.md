# Câu hỏi phản biện và trả lời — kiến trúc HDFS

1. **Vì sao đưa HDFS vào giữa?** HDFS giữ snapshot Parquet có thể đọc lại trước transform và report canonical có thể verify độc lập. Lựa chọn này làm luồng và provenance rõ hơn trong mục tiêu đồ án; nó thêm I/O và không chứng minh hiệu năng tốt hơn.

2. **Spark có đọc lại snapshot thật trước transform không?** Có. Pipeline ghi `raw/movies/` và `raw/ratings/` Parquet vào HDFS, đọc schema/count/values từ HDFS rồi mới cấp dữ liệu cho transform. Integration test và accepted MovieLens runs xác nhận các đường dẫn này.

3. **Report canonical nằm ở đâu?** `hdfs://namenode:9000/bda501/movielens/runs/<run-id>/report/movies`. Bản host `outputs/<run-id>/report/movies/` là export tiện dụng và phải byte-match report HDFS.

4. **Tại sao cần verifier riêng?** Pipeline không tự là oracle của chính nó. Verifier riêng đối chiếu CSV nguồn với MySQL, MongoDB, snapshot Parquet, report canonical HDFS và host export; kiểm schema, giá trị, counts, title, keys và hash.

5. **CSV có phải nguồn ingest không?** Không. Seed-job dùng CSV để khởi tạo MySQL/MongoDB. Spark ingestion chỉ đọc hai DB. CSV chỉ được mount vào verifier riêng để làm expected độc lập.

6. **Có thể dùng lại cùng `run-id` để chạy lại không?** Không. Namespace HDFS dùng exclusive reservation marker; run ID cũ bị từ chối, kể cả lần trước thất bại. Chọn ID mới và giữ failure artifacts.

7. **HDFS ở đây có HA hoặc chịu lỗi node không?** Không. Đây là một NameNode và một DataNode, `dfs.replication=1`, chạy trong Compose project riêng. Không có failover, cluster fault tolerance hoặc bảo đảm production.

8. **`docker compose down` có xóa snapshot không?** Không. `down` dừng containers/network nhưng giữ named volumes. `down -v` mới có thể xóa volumes; không dùng nếu cần bảo toàn DB/HDFS data và evidence.

9. **Kết quả MovieLens đã kiểm thế nào?** Accepted runs `hdfs-accept-20261222-b` và `hdfs-accept-20261222-c` dùng cùng manifest SHA `696d65a3dfceac7c45750ad32df2c259311949efec81f0f144fdfb91ebc9e436`. Verifier báo 9.742 movies, 100.836 ratings, 610 users, 18 unrated. Toàn report so title/count chính xác và avg `abs_tol=1e-9`; digest report HDFS cả hai run là `b4c16b4f923981e6ccb4ed63f8110caad3cc27db141daf11337ac55cfbb78cef`. Movie 1076 giữ count 0 và average NULL.

10. **Tái lập có phải trên máy thành viên khác không?** Chưa. Clone sạch cùng Linux host đã tải dataset mới, dùng secrets, DB/HDFS volumes và output mới, rồi run/verify pass. Build layer cache đã được tái sử dụng; không phải build không cache hoặc kiểm Windows/macOS/máy khác. Xem `docs/evidence/reproducibility.json`.

11. **Có benchmark Spark với Python hoặc cấu hình cluster không?** Không. Đây là đánh giá tính đúng, hành vi lỗi và tái lập trên full batch nhỏ; không kết luận tốc độ/throughput hay khả năng scale-out.

12. **Seed có atomic giữa MySQL và MongoDB không?** Không có distributed transaction. Lỗi giữa chừng có thể để lại một nguồn ở trạng thái pending; readiness mismatch bị từ chối và không được giả định dữ liệu đã hoàn chỉnh.

13. **Run ID mới có tạo snapshot nhất quán xuyên hai DB không?** Không. Đồ án giả định nguồn bất biến trong lúc run. Không có transaction/snapshot chung giữa MySQL, MongoDB và HDFS.

14. **Spark local[2] là cluster?** Không. Đó là hai worker threads trên một host. HDFS container không biến job thành Spark/YARN cluster.

15. **Credentials và ports được xử lý ra sao?** `.env` local mode 0600, bị ignore; Spark dùng read-only DB accounts, seed dùng accounts riêng; DB/HDFS không publish business ports ra host. Đây là bảo vệ cho local demo, không thay secrets manager/TLS production.

16. **Nếu demo live lỗi thì trình bày gì?** Giữ `failure.json`, nói rõ live run lỗi và không tái sử dụng ID. Có thể trình bày accepted run b với nhãn “đã chạy trước”, mở verification/evidence và không gọi đó là kết quả live.

17. **Có bỏ các phim chưa được chấm không?** Không. LEFT JOIN giữ toàn bộ danh mục; `rating_count=0`, `avg_rating=NULL`. NULL không đồng nghĩa với rating 0.

18. **Scope dự án đã hoàn thành có bao gồm mọi yêu cầu của trường chưa?** Chưa thể xác nhận rubric/mẫu bìa vì chưa được cung cấp; nhóm cần đối chiếu riêng trước khi nộp.
