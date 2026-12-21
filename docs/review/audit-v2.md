# Rà soát lần hai theo yêu cầu người dùng

## Baseline và phương pháp

Baseline được audit độc lập là `bedc424`, không phải một checkpoint được chọn theo checkbox. Auditor read-only đã chạy lại 63 unit tests; tính lại hai report từ CSV hiện có bằng verifier Python; so report toàn bộ theo khóa/title/count/avg. Audit không bật DB để chạy integration/E2E, nên log 5 integration/4 E2E/partial1 được phân loại là bằng chứng lịch sử. Người thực thi đang sửa và sẽ chạy lại các gate trên revision mới.

## Findings đã xác minh ở baseline

| Mã | Mức độ | Phát hiện | Hướng xử lý |
|---|---|---|---|
| A1 | P1 | Accepted summary và per-run software-versions mang image ID khác nhau; collector inspect mutable tag hiện tại | Không sửa hash quá khứ; chạy mới với image content ID cố định và build revision/package fingerprint ghi trước run |
| A2 | P1 | Collector có thể PASS hai report không tồn tại hoặc nuốt trùng ID qua dictionary | Gate thiếu/rỗng/trùng/schema/count/identity/provenance phải fail; regression và collector không chạy khi import |
| A3 | P2 | Reverify thất bại vẫn giữ verification passed cũ | Verification lifecycle rõ; lần lỗi vô hiệu passed cũ, không xóa metrics ingestion thành công |
| A4 | P2 | Verifier nhận record thiếu/dư trường, int() cắt float và Python bool bằng int | Strict field count, không cast mất thông tin, kiểm type/range dữ liệu raw |
| A5 | P2 | Duplicate header làm DictReader âm thầm ghi đè cột | Từ chối tên header lặp, vẫn cho phép genres/timestamp hợp lệ |
| A6 | P2 | Readiness cardinality/grammar/count type chưa strict | Sửa trong phạm vi nguồn hiện có, không hoãn thành PASS ngầm |
| A7 | P2 | Builders/release validator hardcode run/test/page/slide totals | Đọc shared evidence, 10 chương, nội dung bảng/notes/charts và consistency thay fixed page count |

## Ma trận plan tại baseline (không phải kết luận sau sửa)

| Task | Audit baseline | Giải thích |
|---|---|---|
| 1 Repository/contracts | PASS | Ignore/shell/hygiene đạt |
| 2 Runtime/connectors | PASS theo log + cấu hình | Chưa chạy live lại trong audit read-only |
| 3 Download/profile | PARTIAL | Duplicate header chưa bị chặn |
| 4 Seed/readiness | PARTIAL | Metadata chưa strict |
| 5 Ingest/lifecycle | PASS | Mongo pre-cast/terminal lỗi cũ đã có regression đạt |
| 6 Aggregation/verifier | PARTIAL | Report hiện tại đúng nhưng verifier còn false-PASS/stale-pass |
| 7 E2E/negative | PASS theo evidence lịch sử | Không gọi là live audit mới |
| 8 Accepted evidence | PARTIAL | Dữ liệu đúng nhưng runtime provenance mâu thuẫn và collector lỏng |
| 9 Reproduction | PASS theo log | Cache/cùng host được công khai |
| 10 Report | PARTIAL | 7 chương/9 trang đọc được nhưng chưa đáp ứng yêu cầu học thuật mới |
| 11 Slides/demo | PARTIAL | Notes có, validators nội dung yếu; user yêu cầu làm lại light Material |
| 12 Release | PARTIAL | Gate có thể PASS các artifact/evidence stale |

## Những lỗi cũ không tái xuất hiện

Pre-cast fractional Mongo IDs, terminal metrics success khi state/shutdown lỗi và record CSV toàn rỗng đã được sửa ở lần trước và regression audit đạt. Quote/whitespace title của hai report hiện có so đầy đủ với CSV đạt. Không gộp các lỗi mới trong verifier thành tái phát lỗi Mongo reader.

## Quy tắc kết luận lần sửa này

Không coi luồng happy path đúng là mọi gate đã đúng. Bằng chứng cũ còn được giữ như lịch sử; accepted evidence mới phải có image/revision ghi từ runtime thực và report bytes được verification ràng buộc. Nếu một finding chưa được kiểm lại, trạng thái còn OPEN thay vì ghi PASS. Báo cáo/slide chỉ dùng accepted set sau khi các sửa runtime và verification đã qua suite và đối chiếu mới.

## Kết quả sửa và acceptance mới

Runtime được commit local tại `c72079983e4ceaf98636f907869f582a30aa8248`. Parent đã đọc diff và chạy lại toàn bộ unit: 112 passed, integration 5 passed/1 opt-in skipped, E2E 4 passed. Đây là 121 passed trong suite; partial-seed chạy riêng 1 passed (không cộng vào suite). MySQL và MongoDB đã bị dừng riêng; CLI exit2 và không có success metrics. Log tại `docs/evidence/fixture/acceptance.log`.

- **A1/A2:** image được wrapper pin bằng content ID trước execution; build ghi revision và package fingerprint, runtime tự đối chiếu package bytes. Hai run `academic-01`/`academic-02` so toàn bộ 9.742 report rows, CSV–DB–Parquet values, DB version thật và verification report digests; collector fail-closed và không tra mutable tag. Không “sửa đúng” provenance cũ; final-01/02 được giữ như lịch sử đã bị supersede.
- **A3/A4:** baseline regressions 34 failed/8 passed; bổ sung provenance/DB keys 2 failed và thay report khi verification 1 failed; targeted cuối 44 passed. Parent còn tái hiện lỗi CLI checksum preflight trước lifecycle: 1 failed, sửa rồi 1 passed. Reverify lỗi thu hồi passed cũ và không in connector text; không xóa metrics ingestion.
- **A5/A6:** header trùng bị chặn trước DB; marker đúng một bản mỗi bên, allowlist dataset, SHA lowercase64, counts int thực (không float/bool), movies>0/ratings>=0. Zero ratings/NULL/title exact không bị làm yếu.
- **A7:** report/deck đọc shared accepted evidence; semantic validator kiểm 10 chương, đủ references, từng matrix table DOCX–PDF và từng cell table PPTX–PDF bằng crop đúng tọa độ; chart values và notes truy về report. Không hardcode số trang/slide để giả PASS; compatibility builders không tạo lại bản cũ. Visual là gate riêng gắn SHA PDF, không suy từ export hoặc text readback.

Clone sạch namespace `bda501-repro-academic` tại cùng host đã build/download/seed/run/verify với secrets/DB volumes/output mới, đối chiếu accepted đạt; có cache Docker, không nhận là đa nền tảng. Demo namespace `bda501-demo`, run `demo-academic-01` đã đọc hai DB thật và verify đạt. Containers được dừng, volumes giữ lại.

**Trạng thái:** A1–A6 CLOSED theo regression và acceptance. A7 đã qua programmatic readback; visual/release gate được ghi riêng trong `docs/evidence/academic-revision/` sau review toàn bộ artifacts. Không tuyên bố không còn mọi lỗi hoặc chống nguồn bị ghi đồng thời.
## Chốt sửa tương thích BSON long và cập nhật học thuật

Parent phát hiện raw verifier dùng `type(...) is int` làm từ chối `bson.int64.Int64` dù contract cho BSON long. Regression thật: 1 failed/4 passed, sửa giữ int-subclass nhưng loại bool/double: 5 passed. Runtime cuối `efd97d457be0170fa47354006cc9d921cdb40d93`. Acceptance cuối: 126 passed (unit117/integration5/E2E4), 1 opt-in skipped; partial-seed riêng 1 passed. Accepted `academic-03`/`academic-04`, clone `bda501-repro-academic-v2` và demo `demo-academic-02` đã chạy lại sau sửa, không dùng kết quả revision cũ để chứng nhận revision mới.

Review học thuật đã được xử lý: bỏ future work metadata lỗi thời; thay Java/rubric bằng phạm vi tương thích thực nghiệm; thêm công thức tổng điểm, miền thống kê gồm zero và quy tắc P90; tách tài liệu connector khỏi phát hiện regression nội bộ; bổ sung Bảng7.4 truy vết RQ/FR/NFR→artifact/run/revision. Bảng7.1 lấy cột quan sát từ metrics/verification, không nhân đôi biến profile. Bibliography hai bài có venue/pages/DOI; không thêm nguồn chỉ để tăng số lượng. Report32trang/10chương/6hình/13bảng/12references; deck20slide/9bảng/4charteditable.
**Gate visual cuối:** parent đã kiểm toàn bộ 32 trang và 20 slide, zoom các bảng/sơ đồ/biểu đồ nhạy bố cục. Sửa slide10 đè note và paragraph tail gần-trang-trắng; PDF hashes ràng buộc trong visual-review.json. A7 CLOSED theo semantic readback + visual gate; không suy PASS từ export.
## Review visual đến muộn — đã xử lý

Batch `deleg_eb81c695` xác nhận cấu trúc/nội dung nhất quán, nhưng phát hiện overflow nhãn Hình4.1, chữ kiến trúc slide7 nhỏ và notes cắt giữa từ. Đã sửa nhãn trong hình báo cáo; thay bitmap A4 ở slide7 bằng sơ đồ landscape native editable 17–20pt; notes lấy nguyên đoạn và báo rõ trích đoạn. Validator kiểm mỗi paragraph notes thuộc nguyên đoạn báo cáo; 2 document regression tests passed, gồm cố ý cắt note và buộc gate từ chối. Finding overlap slide10 thuộc bản cũ (review còn thấy academic-01); ảnh final đã hết overlap và được parent mở lại xác nhận. Readback toàn bộ và hash-bound visual/release gate chạy lại; runtime/data không đổi.
