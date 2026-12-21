"""Create ten editable slides and notes using the accepted run evidence."""
from pathlib import Path
import json
import subprocess
from pptx import Presentation
from pptx.util import Inches, Pt
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
ROOT=Path(__file__).resolve().parents[2]
OUT=ROOT/'docs/slides';OUT.mkdir(parents=True,exist_ok=True)
e=json.loads((ROOT/'docs/evidence/movielens-final-01/metrics.json').read_text())
refs=(ROOT/'docs/sources/references.txt').read_text()
slides=[
('Hai nguồn, một báo cáo kiểm chứng được',[
 'BDA501 · MySQL & MongoDB → Spark',
 'MovieLens ml-latest-small · full batch · local[2]',
 'Nhóm 4 người: họ tên/MSSV [CẦN ĐIỀN]',
 'Run chuẩn movielens-final-01 · 21/12/2026'],
 'Mở đầu bằng mục tiêu ingestion đa nguồn, không phải hệ gợi ý phim. Nhóm điền tên/MSSV trước khi nộp. Dữ liệu được seed vào hai DB để mô phỏng hai hệ nguồn; không nói đây là kiến trúc thật của MovieLens. Kết quả hôm nay được truy về run movielens-final-01 và bộ evidence đã lưu.'),
('Vì sao chọn MovieLens?',[
 'movies và ratings có khóa chung movieId',
 'Câu hỏi hẹp: số lượt, điểm trung bình, phim chưa chấm',
 'Quote / Unicode / whitespace là case dữ liệu thật',
 'Bản latest có thể đổi → ghi checksum, không chỉ ghi URL [1]'],
 'MovieLens đơn giản hóa phần nghiệp vụ để tập trung vào connector và chất lượng dữ liệu. Không diễn giải rating là thước đo chất lượng khách quan hoặc làm bảng xếp hạng phim. Trang GroupLens cảnh báo latest thay đổi; source ID trong manifest là checksum ZIP đã dùng. Đây là demo học phần, không phải benchmark nghiên cứu trên một tập latest không xác định.'),
('Phạm vi được giữ nhỏ và rõ',[
 'Đọc trực tiếp MySQL bằng JDBC, Mongo bằng connector',
 'Parquet snapshot → group ratings → LEFT JOIN movies',
 'Không Kafka / streaming / HDFS / ML / dashboard',
 'Docker Compose đóng gói runtime, không biến local thành cluster'],
 'Spark chạy local[2], tức hai worker threads trên cùng máy chứ không phải hai node. Docker giúp nhóm dùng cùng Java/Spark/connector nhưng không chứng minh khả năng scale-out. Gói apt/build tooling chưa snapshot nên cũng không hứa mọi lần build tương lai giống từng byte. Mỗi điểm ngoài phạm vi chỉ là hướng phát triển, không nhận là đã làm.'),
('Schema và toàn vẹn dữ liệu',[
 'MySQL: movie_id INT PK · title VARCHAR(512)',
 'Mongo: user_id / movie_id · rating double',
 'ID nguyên dương · rating 0.5–5.0 theo bước 0.5',
 'Không duplicate / orphan / cast mất dữ liệu'],
 'Không dùng Mongo _id để nối. Khóa cặp user_id/movie_id được kiểm cả ở nguồn và DataFrame, không tin index thay cho validation. Danh mục rỗng bị từ chối; ratings có thể rỗng nếu metadata đúng. Khi ratings rỗng, mọi phim vẫn phải có count 0 và avg NULL. Title giữ nguyên cả khoảng trắng, không chuẩn hóa âm thầm.'),
('Luồng ingestion và ranh giới quyền',[],
 'CSV chỉ được mount cho seed/profile/verifier, không mount vào spark-job ingest. Seed-job có tài khoản ghi riêng; Spark chỉ có read credentials. Hai marker ready phải cùng dataset/source ID/counts. Parquet được đọc lại rồi mới transform. Mạng Compose không publish cổng DB. Không có transaction xuyên hai DB: nguồn phải bất biến trong phép demo/đối chiếu.'),
('Hai connector, một hợp đồng đầu ra',[
 'JDBC: driver class + URL + read account [2]',
 'MongoDB: format mongodb + explicit schema [3]',
 'JAR nằm sẵn trong image; không tải lúc ingest',
 'Group trước LEFT JOIN; count=0 nhưng avg giữ NULL'],
 'Connector/J và Mongo Spark Connector được pin đúng artifact Scala 2.12 và smoke-test thật. Java 17 được dùng vì runtime này đã đọc thành công cả hai DB; nếu rubric yêu cầu Java 11 cần kiểm lại. Trước khi success, job đọc CSV report lại và tính expected độc lập bằng Python từ snapshot. Đọc CSV ở verifier là đối chiếu, không phải lén dùng CSV làm nguồn Spark.'),
('Kiểm số lượng và cả nội dung',[
 '63 unit + 5 integration + 4 E2E passed',
 '1 test opt-in skipped; partial-seed đã chạy riêng và pass',
 'Dừng từng DB / sai credential / pending / trùng run ID',
 'Verifier phát hiện title/avg sai dù counts không đổi'],
 'Nêu rõ skip không phải pass. Acceptance dùng namespace mới và kiểm DB ngừng thật, không tự khởi động phụ thuộc. Partial seed có prefix Mongo và marker pending, MySQL rollback; ingest từ chối. Đã phát hiện lỗi quote của phim 7789 và whitespace phim 27008 khi chạy MovieLens; regression từng lỗi được quan sát fail rồi pass. Evidence ghi test và quét secret, không chứa mật khẩu.'),
('Kết quả run thật: movielens-final-01',[
 f"{e['report_rows']:,} phim · {e['total_rating_count']:,} ratings",
 f"{e['distinct_users']} users · {e['unrated_movies']} phim chưa chấm",
 'Toàn CSV–DB–Parquet–report đã đối chiếu',
 'Run movielens-final-02 giống theo giá trị; avg abs_tol=1e-9'],
 'Nguồn bảng số liệu là docs/evidence/movielens-final-01/metrics.json và verification.json. Toy Story id 1 có 215 ratings, avg khoảng 3.92093; phim id 1076 chưa chấm có count 0/avg NULL. Không gọi avg NULL là điểm 0. Không so bytes file vì Spark có partition/metadata khác nhau; so khóa/title/count exact và avg tolerance. Đây không phải benchmark hiệu năng.'),
('Demo và tái lập',[
 './project.sh up → run --dataset movielens --run-id ID_MOI',
 './project.sh verify --run-id ID_MOI',
 'Mở report / metrics / phim 1076 chưa chấm',
 'Clone sạch cùng host đạt; không dùng lại volumes/output'],
 'Trước buổi trình bày kiểm Docker, DB healthy, metadata đúng và ID chưa tồn tại. Namespace demo riêng đã chạy seed→run→verify. Nếu live lỗi, nói rõ lỗi và mở bộ evidence của movielens-final-01, không giả rằng evidence cũ là kết quả mới. Repro ở bda501-repro-final dùng secrets/dataset/volumes/output mới; Docker cache được dùng lại. Chưa kiểm máy thành viên khác hoặc Windows/macOS.'),
('Kết luận và giới hạn',[
 'Đã chứng minh đường dữ liệu và khả năng kiểm toán',
 'Không transaction xuyên DB; giữ nguồn bất biến',
 'local[2] + driver-side verifier chỉ dành cho bộ nhỏ',
 'Tiếp theo: thử máy nhóm khác, kiểm rubric và điền thông tin'],
 'Kết luận vừa đủ evidence: hai connector thật hoạt động, phim chưa chấm không bị mất, errors không bị báo success, clone sạch cùng host tái lập. Không hứa production hoặc tốc độ vượt trội. Nhóm điền bốn tên/MSSV, giảng viên/lớp và rà rubric. Remote chưa push vì cần người dùng duyệt. Nguồn chính thức và điều kiện dữ liệu dưới đây.\n\n'+refs+'\nDữ liệu: Harper–Konstan 2015, DOI 10.1145/2827872. Trích dữ liệu chịu điều kiện GroupLens; không hàm ý bảo trợ. Evidence nội bộ: docs/evidence/movielens-final-01/ và accepted-run.json.')]
prs=Presentation();prs.slide_width=Inches(13.333);prs.slide_height=Inches(7.5)
BG='0F172A';FG='F1F5F9';MUTED='94A3B8';ACC='38BDF8'
def text(slide,x,y,w,h,value,size,color=FG,bold=False):
    shape=slide.shapes.add_textbox(Inches(x),Inches(y),Inches(w),Inches(h))
    tf=shape.text_frame;tf.word_wrap=True
    for i,line in enumerate(value.split('\n')):
        p=tf.paragraphs[0] if i==0 else tf.add_paragraph();p.text=line;p.font.name='DejaVu Sans';p.font.size=Pt(size);p.font.color.rgb=RGBColor.from_string(color);p.font.bold=bold
        p.space_after=Pt(12)
    return shape
for i,(title,bullets,notes) in enumerate(slides,1):
    s=prs.slides.add_slide(prs.slide_layouts[6]);s.background.fill.solid();s.background.fill.fore_color.rgb=RGBColor.from_string(BG)
    bar=s.shapes.add_shape(MSO_SHAPE.RECTANGLE,0,0,prs.slide_width,Inches(.10));bar.fill.solid();bar.fill.fore_color.rgb=RGBColor.from_string(ACC);bar.line.fill.background()
    text(s,.65,.35,11.9,.35,f'BDA501  /  MOVIELENS INGESTION  /  {i:02}',12,MUTED)
    text(s,.65,1.05,12,1.2,title,31,FG,True)
    if i==5:
        s.shapes.add_picture(str(ROOT/'docs/assets/architecture.png'), Inches(.65), Inches(2.25), width=Inches(12))
    elif i==8:
        for j,(value,label) in enumerate([(f"{e['report_rows']:,}",'phim / report rows'),(f"{e['total_rating_count']:,}",'ratings bảo toàn'),(str(e['unrated_movies']),'phim chưa chấm')]):
            x=.7+j*4.2
            shape=s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE,Inches(x),Inches(2.5),Inches(3.9),Inches(1.65));shape.fill.solid();shape.fill.fore_color.rgb=RGBColor.from_string('1E293B');shape.line.fill.background()
            text(s,x+.15,2.65,3.6,.7,value,38,ACC,True);text(s,x+.15,3.5,3.6,.45,label,16)
        text(s,.8,4.5,11.8,1.8,'610 users · CSV–DB–Parquet–report: passed\nRun movielens-final-02 giống về giá trị · avg abs_tol=1e-9',24)
    else:
        text(s,.85,2.5,11.8,3.6,'\n'.join('• '+b for b in bullets),24 if i!=9 else 22)
    foot='Run chuẩn: movielens-final-01  |  Evidence: docs/evidence/movielens-final-01/'
    if i in (2,6,10):foot+='  |  [1] GroupLens  [2] Spark JDBC  [3] MongoDB'
    text(s,.65,7.0,12,.3,foot,10,MUTED)
    s.notes_slide.notes_text_frame.text=notes
prs.save(OUT/'ThuyetTrinh.pptx')
outline='\n\n'.join(f'# {i}. {t}\n'+'\n'.join('- '+b for b in bs)+'\n\nGhi chú: '+n for i,(t,bs,n) in enumerate(slides,1))
(OUT/'outline.md').write_text(outline)
subprocess.run(['libreoffice','-env:UserInstallation=file://'+str(ROOT/'.superpowers/lo-slides'),'--headless','--convert-to','pdf','--outdir',str(OUT),str(OUT/'ThuyetTrinh.pptx')],check=True)
print('Created 10 slides with notes and exported PDF')
