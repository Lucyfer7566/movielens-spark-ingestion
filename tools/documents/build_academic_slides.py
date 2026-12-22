"""Material-inspired light presentation, derived from the validated academic report."""
from pathlib import Path
import json
from pptx import Presentation
from pptx.util import Inches, Pt
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.chart import XL_CHART_TYPE, XL_LEGEND_POSITION, XL_LABEL_POSITION
from pptx.chart.data import CategoryChartData
from build_academic_report import hdfs_template_values
ROOT=Path(__file__).resolve().parents[2]
OUT=ROOT/'docs/slides'
C={'surface':'F8FAFF','card':'FFFFFF','primary':'0B57D0','container':'E8F0FE','text':'202124','muted':'5F6368','outline':'DADCE0','teal':'00796B','amber':'8A4F00','error':'B3261E'}
def load(p):return json.loads((ROOT/p).read_text())
PIPELINE_HEADER='BDA501  /  MYSQL + MONGODB → SPARK → HDFS'
def hdfs_runtime_label(metrics):
    values=hdfs_template_values(metrics)
    return f"{values['hadoop_client_version']} / {values['hdfs_server_version']}"
def fmt(n,d=0):return f'{n:,.{d}f}'.replace(',','X').replace('.',',').replace('X','.')

def build():
    accepted=load('docs/evidence/accepted-run.json');a=load('docs/evidence/academic-revision/analysis.json');host=load('docs/evidence/academic-revision/host.json');team=load('docs/team.json')['members'];report=load('docs/report/build-metadata.json')
    gate=load('docs/evidence/academic-revision/documents.json')['report']
    if gate['status']!='passed' or gate['accepted_run_id']!=accepted['accepted_run_id'] or len(report['report_chapters'])!=10:raise ValueError('Build and validate the final academic report before its slides')
    tests=load('docs/evidence/fixture/test-summary.json')['test_results'];refs=load('docs/sources/academic-references.json');refs=[r for r in refs if r['id'] in report['references']]
    m=load('docs/evidence/'+accepted['accepted_run_id']+'/metrics.json');v=load('docs/evidence/'+accepted['accepted_run_id']+'/verification.json');samples={r['movie_id']:r for r in v['sample_movies']}
    prs=Presentation();prs.slide_width=Inches(13.333);prs.slide_height=Inches(7.5)
    manifest=[]
    import re
    report_text=(ROOT/'docs/report/BaoCao.md').read_text()
    headings=list(re.finditer(r'^(#{1,2}) (.+)$',report_text,re.M))
    excerpts={}
    for index,heading in enumerate(headings):
        boundary=next((other.start() for other in headings[index+1:] if len(other[1])<=len(heading[1])),len(report_text))
        excerpts[heading[2]]=report_text[heading.end():boundary].strip()
    def text(s,x,y,w,h,value,size=22,color='text',bold=False):
        sh=s.shapes.add_textbox(Inches(x),Inches(y),Inches(w),Inches(h));tf=sh.text_frame;tf.word_wrap=True
        tf.margin_left=tf.margin_right=Inches(.025);tf.margin_top=tf.margin_bottom=Inches(.015)
        for j,line in enumerate(str(value).split('\n')):
            p=tf.paragraphs[0] if j==0 else tf.add_paragraph();p.text=line;p.font.name='Roboto';p.font.size=Pt(size);p.font.bold=bold;p.font.color.rgb=RGBColor.from_string(C.get(color,color));p.space_after=Pt(9)
        return sh
    def card(s,x,y,w,h,fill='card'):
        sh=s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE,Inches(x),Inches(y),Inches(w),Inches(h));sh.fill.solid();sh.fill.fore_color.rgb=RGBColor.from_string(C[fill]);sh.line.fill.background();return sh
    def new(title,sections,notes,required=(),source='Nguồn: báo cáo học thuật và evidence của đồ án.'):
        s=prs.slides.add_slide(prs.slide_layouts[6]);s.background.fill.solid();s.background.fill.fore_color.rgb=RGBColor.from_string(C['surface'])
        i=len(prs.slides);text(s,.6,.25,12,.3,PIPELINE_HEADER,11,'primary',True)
        text(s,.6,.85,12.1,1.0,title,30 if len(title)<65 else 28,'text',True)
        text(s,.6,6.91,11.9,.36,source,10,'muted');text(s,12.55,6.91,.45,.36,f'{i:02}',11,'primary',True)
        passages=[]
        for section in sections:
            source_text=excerpts.get(section,'')
            blocks=source_text.split('\n\n');selected=[]
            for block in blocks:
                if selected and len('\n\n'.join(selected+[block]))>1800:break
                selected.append(block)
            passage='\n\n'.join(selected)
            if passage!=source_text:passage+='\n\n(Trích nguyên đoạn; xem đầy đủ mục '+section+' trong báo cáo.)'
            passages.append(passage)
        speaker='\n\n'.join(passages)
        if len(speaker)<100:raise ValueError('Missing substantive report passage for notes: '+str(sections))
        s.notes_slide.notes_text_frame.text='Đối chiếu báo cáo: '+', '.join(sections)+'.\n\n'+speaker+'\n\nRun chuẩn: '+accepted['accepted_run_id']
        manifest.append({'title':title,'report_sections':sections,'required_text':list(required),'chart_values':[]})
        return s
    def table(s,x,y,w,h,headers,rows,widths=None,size=17):
        sh=s.shapes.add_table(len(rows)+1,len(headers),Inches(x),Inches(y),Inches(w),Inches(h));t=sh.table
        if widths:
            for col,ratio in zip(t.columns,widths):col.width=Inches(w*ratio)
        for ri,row in enumerate([headers]+rows):
            for ci,value in enumerate(row):
                cell=t.cell(ri,ci);cell.text=str(value);cell.margin_left=cell.margin_right=Inches(.12);cell.margin_top=cell.margin_bottom=Inches(.07)
                cell.fill.solid();cell.fill.fore_color.rgb=RGBColor.from_string(C['container'] if ri==0 else ('FFFFFF' if ri%2 else 'F1F5FD'))
                for p in cell.text_frame.paragraphs:
                    p.font.name='Roboto';p.font.size=Pt(size);p.font.bold=ri==0;p.font.color.rgb=RGBColor.from_string(C['primary'] if ri==0 else C['text']);p.space_after=Pt(3)
        return sh
    def chart(s,labels,values,title,unit):
        data=CategoryChartData();data.categories=labels;data.add_series(unit,values)
        sh=s.shapes.add_chart(XL_CHART_TYPE.COLUMN_CLUSTERED,Inches(.7),Inches(1.95),Inches(8.6),Inches(4.55),data);ch=sh.chart;ch.has_legend=False
        ch.chart_style=10;ch.chart_title.text_frame.text=title;ch.has_title=False
        ch.value_axis.minimum_scale=0;ch.value_axis.tick_labels.font.size=Pt(12);ch.value_axis.tick_labels.number_format='#,##0'
        ch.category_axis.tick_labels.font.size=Pt(14);ch.category_axis.tick_labels.font.name='Roboto'
        plot=ch.plots[0];plot.gap_width=55;plot.has_data_labels=True;plot.data_labels.position=XL_LABEL_POSITION.OUTSIDE_END;plot.data_labels.font.size=Pt(13);plot.data_labels.number_format='#,##0'
        series=ch.series[0];series.format.fill.solid();series.format.fill.fore_color.rgb=RGBColor.from_string(C['primary']);series.format.line.fill.background()
        manifest[-1]['chart_values']=[list(values)]
        text(s,.9,1.62,8,.28,unit,13,'muted')
        return ch
    # 01 — identity is real, without personal dates/email.
    s=new('Ingest data from MySQL, MongoDB to Spark',['1. Introduction'],'Giới thiệu câu hỏi nghiên cứu về bảo toàn dữ liệu, hành vi lỗi và tái lập. Đây là hai hệ nguồn mô phỏng được seed từ CSV MovieLens; không phải kiến trúc thật của GroupLens. Các thành viên chỉ được ghi nhận từ tên và mã học viên do người dùng cung cấp, không suy đoán phân công.',[x['student_id'] for x in team])
    text(s,.8,2.05,5.4,2.0,'Một pipeline đa nguồn\nMột kết quả có thể kiểm toán',30,'primary',True)
    text(s,.8,4.55,5.4,1.15,'MovieLens ml-latest-small\nFull batch · Spark local[2]',22)
    table(s,6.7,2.0,5.8,3.4,['Họ và tên','Mã học viên'],[[x['name'],x['student_id']] for x in team],[.58,.42],18)
    instructor=load('docs/team.json').get('instructor')
    if instructor:
        text(s,.8,6.05,11.7,.55,'Giảng viên hướng dẫn: '+instructor,22,'primary',True)
        manifest[-1]['required_text'].append(instructor)
    # 02 — questions rather than a generic feature list.
    s=new('Bài toán không chỉ là đếm đủ dòng',['1.2. Problem Statement','1.3. Motivation, mục tiêu và câu hỏi đánh giá'],'Đầu vào là danh mục M và tương tác R; report phải giữ toàn danh mục, đúng title/count/average. Ba RQ là tiêu chí của đồ án: RQ1 kiểm nội dung, RQ2 kiểm lỗi, RQ3 kiểm lặp lại. Chúng không phải giả thuyết Spark nhanh hơn công cụ khác.')
    for x,tag,head,body in [(.7,'RQ1','Bảo toàn dữ liệu','CSV → DB → Parquet → report\nGiữ cả phim chưa chấm'),(4.9,'RQ2','Không báo success sai','Lỗi nguồn / kiểu / lifecycle\nPhải từ chối rõ ràng'),(9.1,'RQ3','Có thể tái lập','Run lặp + clone sạch\nSo giá trị, không so bytes')]:
        card(s,x,2.05,3.55,3.85);text(s,x+.22,2.3,3.1,.45,tag,18,'primary',True);text(s,x+.22,3.02,3.1,.8,head,25,'text',True);text(s,x+.22,4.1,3.1,1.5,body,20)
    # 03
    s=new('Cơ sở liên quan: dữ liệu, mô hình và vị trí đồ án',['2.1. Công trình liên quan và định vị đồ án','2.2. Ingestion đa nguồn và lựa chọn phương án'],'Harper–Konstan cung cấp bối cảnh và giới hạn MovieLens; Armbrust và cộng sự giải thích DataFrame/Catalyst. Đồ án không đề xuất thuật toán tổng hợp mới và không tái sử dụng benchmark từ bài Spark SQL như kết quả thực nghiệm. So sánh CSV/Python/Spark trong report là định tính.',source='Nguồn: Harper–Konstan 2015 [1]; Armbrust et al. 2015 [2]; báo cáo §2.')
    table(s,.7,2,11.95,3.7,['Chủ đề','Điểm rút ra','Áp dụng trong đồ án'],[['MovieLens [1]','Nguồn có lịch sử và sai lệch thu thập','Định danh bản dữ liệu; giới hạn diễn giải'],['Spark SQL [2]','DataFrame có schema, kế hoạch logic','Hai connector, group và LEFT JOIN'],['Đồ án hiện tại','Ứng dụng kỹ thuật có kiểm toán','Validation trước cast; expected độc lập']],[.22,.36,.42],19)
    # 04
    s=new('Dữ liệu nhỏ, nhưng hợp đồng phải rõ',['3.1. Nguồn gốc và đặc điểm','3.2. Cấu trúc và định dạng'],'Nguồn latest có thể đổi, nên checksum định danh bản ZIP thay vì dùng một con số quảng bá. Bảng dùng đúng năm cột nghiệp vụ: movie_id/title và user_id/movie_id/rating. Genres và timestamp không tham gia phép tổng hợp.',[fmt(a['movies_rows']),fmt(a['ratings_rows']),str(a['distinct_users'])],source='Nguồn: manifest đã ghi, CSV profile và README GroupLens [3][12].')
    table(s,.7,2.1,8.1,3.65,['Nguồn','Trường','Hợp đồng'],[['MySQL movies','movie_id, title','PK nguyên dương; UTF-8, giữ title'],['Mongo ratings','user_id, movie_id','BSON int/long; unique cặp khóa'],['Mongo ratings','rating','0,5–5,0 theo bước 0,5']],[.25,.30,.45],18)
    for y,value,label in [(2.15,fmt(a['movies_rows']),'phim'),(3.45,fmt(a['ratings_rows']),'ratings'),(4.75,str(a['distinct_users']),'users')]:
        card(s,9.15,y,3.4,1.05,'container');text(s,9.35,y+.12,1.9,.48,value,28,'primary',True);text(s,11.2,y+.27,1.1,.38,label,15)
    # 05 native chart
    s=new('Điểm 4 xuất hiện nhiều nhất, không đồng nghĩa chất lượng cao nhất',['3.4. Phân bố và giới hạn diễn giải'],'Các cột đếm lượt chấm theo mức điểm, tổng bằng toàn ratings.csv. Mức 4 có số lượt lớn nhất. Đây là phân bố hành vi quan sát, không phải chất lượng phim hoặc độ chính xác mô hình. Không có rating được suy diễn hoặc bổ sung.',source='Nguồn: tính trực tiếp ratings.csv cùng manifest; báo cáo Hình 3.1.')
    chart(s,[fmt(x['rating'],1) for x in a['rating_distribution']],[x['count'] for x in a['rating_distribution']],'','Số lượt chấm')
    card(s,9.6,2,3,4.1);text(s,9.85,2.3,2.5,.6,'Phân tích',21,'primary',True);text(s,9.85,3.15,2.5,2.6,'Không cân bằng mức điểm\nKhông suy ra chất lượng phim\nKhông là benchmark ML',20)
    # 06 native chart
    s=new('Nhiều phim có ít lượt chấm; 18 phim không có lượt nào',['3.4. Phân bố và giới hạn diễn giải','7.1. Các chức năng đã hoàn thành và đối chiếu dữ liệu'],'Median thấp hơn mean và nhóm1–5 rất lớn thể hiện phân bố lệch. Giữ18phimzero là tiêu chí cụ thể của LEFT JOIN; coverage cao không cho phép bỏ nhóm này. Các khoảng loại trừ nhau và tổng bằng9742.',[str(a['unrated_movies'])],source='Nguồn: movies.csv + ratings.csv; báo cáo Hình 3.2.')
    chart(s,[x['bin'] for x in a['ratings_per_movie']['bins']],[x['movies'] for x in a['ratings_per_movie']['bins']],'','Số phim theo số lượt chấm')
    text(s,9.65,2.4,2.8,3.5,f"Median: {fmt(a['ratings_per_movie']['median'])}\nMean: {fmt(a['ratings_per_movie']['mean'],2)}\nChưa chấm: {a['unrated_movies']}\nAvg phải là NULL",23,'primary',True)
    # 07
    s=new('Ba miền trách nhiệm, hai nguồn nghiệp vụ',['4.2. Kiến trúc tổng thể và luồng dữ liệu'],'Chỉ seed đọcCSV đểtạoDB. Spark ingest đọcDB bằngreadaccounts vàghiParquet. Verifier cóCSV nhưnglàkiểmtoánriêng. Mũitênsnapshot→reportbiểu thịtransformđọclại snapshot,khônglénđọcCSV. PrivateComposekhônglàTLSproduction. Nguồn phải bấtbiến khi chạy.')
    # Landscape native slide diagram: keep readable 17–20pt labels rather than shrink A4 artwork.
    def node(x,y,w,head,body,fill='container'):
        card(s,x,y,w,1.15,fill);text(s,x+.12,y+.10,w-.24,.40,head,20,'primary',True);text(s,x+.12,y+.52,w-.24,.62,body,17)
    from pptx.enum.shapes import MSO_CONNECTOR
    def arrow(x1,y1,x2,y2,label=''):
        line=s.shapes.add_connector(MSO_CONNECTOR.STRAIGHT,Inches(x1),Inches(y1),Inches(x2),Inches(y2));line.line.color.rgb=RGBColor.from_string(C['primary']);line.line.width=Pt(2)
        # Public editable triangle head; avoid glyph overlap and ambiguous diagonal arrows.
        import math
        angle=math.atan2(y2-y1,x2-x1);cx=x2-.06*math.cos(angle);cy=y2-.06*math.sin(angle)
        head=s.shapes.add_shape(MSO_SHAPE.ISOSCELES_TRIANGLE,Inches(cx-.07),Inches(cy-.07),Inches(.14),Inches(.14))
        head.rotation=math.degrees(angle)+90;head.fill.solid();head.fill.fore_color.rgb=RGBColor.from_string(C['primary']);head.line.fill.background()
        if label:text(s,min(x1,x2)+.02,min(y1,y2)-.30,max(abs(x2-x1),1.1),.3,label,14,'muted')
    text(s,3.05,1.72,9.2,.35,'Compose network · DB read-only · HDFS single-node, project-scoped',17,'muted')
    node(.7,2.7,1.95,'CSV nguồn','movies / ratings','card')
    node(3.1,2.15,2.05,'MySQL','movies · read-only')
    node(3.1,3.8,2.05,'MongoDB','ratings · read-only')
    node(5.85,2.95,2,'Spark','local[2] · 2 connectors')
    node(8.7,2.15,3.65,'HDFS Parquet','raw/movies · raw/ratings')
    node(8.7,3.85,3.65,'HDFS canonical report','CSV · 4 columns')
    arrow(2.65,3.0,3.1,2.72);arrow(2.65,3.5,3.1,4.35)
    arrow(5.15,2.72,5.85,3.3);arrow(5.15,4.35,5.85,3.75)
    arrow(7.85,3.35,8.7,2.72);arrow(8.7,3.25,7.85,3.65);text(s,9.0,3.40,1.2,.25,'read-back',13,'muted')
    arrow(7.85,3.9,8.7,4.35);text(s,5.9,4.25,1.8,.25,'canonical write',12,'muted')
    card(s,3.1,5.45,9.25,.9,'card');text(s,3.3,5.58,8.9,.35,'Verifier độc lập: CSV – MySQL – MongoDB – HDFS',20,'primary',True)
    text(s,3.3,6.0,8.9,.3,'Python expected riêng · values/schema/hash · report export byte-match',16,'muted')
    arrow(1.65,3.85,3.1,5.85);arrow(10.5,5.0,10.5,5.45)

    # 08
    s=new('Tách module theo ranh giới có thể kiểm thử',['4.3. Module và tương tác','5.3. Kiểm hợp đồng trước và sau materialization'],'Không dựa vào indexDB thay cho validationDataFrame. Parserđượcdùngchungtrướcseed; sourceđọcIDkhôngmấtthôngtin; contractskiểmduplicate/orphan; transformkhôngI/O; pipelinequảnlýlifecycle. Các modulecóvai trò,khôngchỉdanhsáchthưviện.')
    table(s,.7,2,11.95,4.25,['Nhóm module','Trách nhiệm','Ranh giới kiểm'],[['download / profile / seed','Chuẩn bị nguồn, ghi có kiểm soát','CSV hợp lệ trước kết nối DB'],['sources / contracts','Đọc DB và xác nhận hợp đồng','Trước cast; sau đọc/snapshot'],['storage / pipeline','HDFS reservation, snapshot read-back, report lifecycle','HDFS URI; failure không success'],['transforms / verifier','Tổng hợp và expected độc lập','Report values/hash/provenance']],[.26,.36,.38],18)
    # 09
    s=new('Group trước, LEFT JOIN sau; NULL không phải 0',['5.1. Mô hình xử lý và công thức','2.3. Mô hình quan hệ, aggregation và LEFT JOIN'],'Vớimỗiphim,cđếmrating,s cộngrating,avg=s/c khic>0. Group trước giúpbảngratingsummarycónhiềunhất1dòng/mỗimovie_id; LEFTJOINgiữM. Invariantscầnnhưngkhôngđủ,nênsoexpectedđộclậptừngdòng.',source='Nguồn: công thức báo cáo §5.1; NULL/JOIN semantics [6][7].')
    card(s,.7,2.05,5.25,3.95,'container');text(s,.95,2.4,4.7,.9,'cₘ = số rating của phim m',24,'primary',True);text(s,.95,3.5,4.7,1.4,'μₘ = tổng điểm / cₘ khi cₘ > 0\nμₘ = NULL khi cₘ = 0',23);text(s,.95,5.35,4.7,.5,'Σ cₘ = |R|  và  |O| = |M|',21,'primary')
    table(s,6.35,2.45,6.1,2.8,['movie_id','count','avg'],[['1','2','4,5'],['2','1','2,5'],['3','0','NULL']],[.34,.33,.33],23)
    # 10
    s=new('Một run chỉ success sau các gate cuối',['4.4. Readiness, lifecycle và lựa chọn kiến trúc','5.5. Các vấn đề kỹ thuật và giải pháp'],'RunIDcũbịtừchối,khôngghiđè. Nguồnpending/mismatchedbịtừchối. Shutdowntrướcsuccesspublicationvàexceptionsuathồimetrics. Verificationcóvòngđờiriêng: reverifythấtbạikhôngđểpassedcũđượchiểulàhiệntại. Đây khôngphảidistributedtransaction/crash-proofcommitlog.')
    s.shapes.add_picture(str(ROOT/'docs/assets/academic/lifecycle.png'),Inches(1.35),Inches(1.95),width=Inches(10.6))
    text(s,1.0,6.3,11.4,.4,'Nguồn phải bất biến · Marker ready không tạo giao dịch xuyên DB',18,'muted')
    # 11
    s=new('Thiết lập thực nghiệm và giới hạn phép đo',['6.1. Phần cứng, phần mềm và cấu hình','6.3. Evaluation Metrics và điều kiện tái lập'],'ĐọcphầncứnghosthiệntạikhôngphảiđoRAMpeakrunquákhứ. Spark2threadslocal,DBnetworkprivate; pinsphầnmềmđượcevidenceghinhận. Tínhlặplạiđượckiểmtrêncùnghost,cócacheDocker;khôngtuyênbốmáythànhviênkhác.',source='Nguồn: host.json, per-run software-versions.json và báo cáo §6.')
    table(s,.7,2,8.3,4.2,['Thành phần','Quan sát'],[['CPU',host['cpu_model']],['CPU logic / RAM',f"{host['cpu_logical']} / {fmt(host['mem_total_kib']/1024**2,2)} GiB"],['Spark / Java',m['runtime']['spark']+' / '+m['runtime']['java']],['Hadoop client / server',hdfs_runtime_label(m)],['Triển khai','local[2] · HDFS Compose · full batch'],['Đánh giá','Counts + values + lỗi + tái lập']],[.35,.65],16)
    text(s,9.4,2.5,3,3.6,'Không đo peak CPU/RAM\nKhông baseline framework\nKhông claim cluster\nKhông suy độ sẵn sàng',21,'primary')
    # 12 native chart
    s=new('Kiểm thử theo lớp; skip được ghi riêng',['6.2. Thiết kế kiểm thử theo lớp','7.2. Kết quả test và ý nghĩa của lỗi được phát hiện'],'Sốpassedlấytừtest-summarymới,khônghardcode. Opt-inpartialseedchạyriêngkhônggộpsuite. KiểmmấtnguồnđượcdừngDBthật,khôngchỉmock. Counts xanhkhôngchứngminhbao phủmọicrash.',source='Nguồn: fixture/test-summary.json, partial-seed log và báo cáo §6–7.')
    chart(s,['Unit','Integration','E2E'],[x['passed'] for x in tests],'','Số test passed')
    text(s,9.6,2.4,2.9,3.7,f"{sum(x['skipped'] for x in tests)} opt-in skipped\nPartial-seed chạy riêng\nDB-down kiểm thật\nFault injection terminal",21)
    # 13
    s=new('Bảo toàn cả số lượng và nội dung',['7.1. Các chức năng đã hoàn thành và đối chiếu dữ liệu'], 'Bảngnàyđối chiếuprofileCSVvàmetrics/verificationDBParquetreport. Cáccon sốkhớpđượcsoquađọcgiátrị,khôngchỉcopyexpected. AvgNULLcase1076đãkiểmtoànreport;haihàngvídụkhôngphảiranking.',[fmt(a['movies_rows']),fmt(a['ratings_rows'])],source='Nguồn: accepted-run.json, metrics/verification/source; báo cáo Bảng 7.1–7.2.')
    table(s,.7,2,8.8,3.6,['Chỉ tiêu','CSV','Snapshot / report'],[['Phim',fmt(a['movies_rows']),fmt(m['report_rows'])],['Ratings',fmt(a['ratings_rows']),fmt(m['total_rating_count'])],['Chưa chấm',str(a['unrated_movies']),str(m['unrated_movies'])],['Toàn giá trị','Nguồn','CSV–DB–Parquet–report: passed']],[.32,.23,.45],20)
    card(s,9.8,2,2.8,3.6,'container');text(s,10.02,2.3,2.3,2.7,'Phim 1076\ncount = 0\navg = NULL\nKhông bị mất',24,'primary',True)
    # 14 native chart
    s=new('Hai khoảng đo không tạo thành benchmark',['7.3. Quan sát thời gian và tính lặp lại'],'Khoảngđolấytừstarted_atvàcompleted_attrongmetrics,hiệnđượcsửađểbao gồmownedshutdowntrướcpublish. So báo cáotheogiátrịđạt. HaiquansátkhôngcóCI,khôngsuyJDBC/Mongobottleneck,khôngsuySparknhanhhơnPython.',source='Nguồn: run timestamps và báo cáo §7.3; không phải thời gian toàn CLI.')
    values=[r['elapsed_seconds'] for r in a['run_observations']];ch=chart(s,['Run 1','Run 2'],values,'','Khoảng xử lý ghi nhận (giây)');ch.plots[0].data_labels.number_format='0.00'
    text(s,9.6,2.4,2.9,3.8,'Cùng nguồn / host\nReport bằng giá trị\nChưa tách chi phí stage\nKhông so framework',22)
    # 15
    s=new('Rà lại gate kiểm chứng, không chỉ happy path',['5.5. Các vấn đề kỹ thuật và giải pháp','7.4. Mức độ đáp ứng yêu cầu'],'Auditv2chỉraverifier/evidencecófalse-PASSmặcdùreporthiệntạitínhlạiđúng. NhữngfindingđượctáihiệnRED→GREEN: thiếu/dưtrường,IDfloat/bool,headertrùng,metadata malformed,staleverification,collectorrỗng/trùngvàimageprovenance. Khôngsửahashquákhứchođẹp;runmớighiactualidentity.',source='Nguồn: docs/review/audit-v2.md và regression logs; báo cáo §5.5, §7.4.')
    table(s,.7,2,11.95,4.2,['Ranh giới','Rủi ro','Gate sửa'],[['CSV / IDs','Cột ghi đè; cast mất dữ liệu','Header/type/range strict trước cast'],['Verification','Lỗi mới còn passed cũ','Lifecycle riêng + ràng buộc report bytes'],['Evidence','Rỗng/trùng khóa; image tag thay đổi','Fail-closed + image content ID/revision'],['Hồ sơ','Counts/layout hardcode vẫn PASS','Shared evidence + so bảng/charts thực']],[.22,.38,.40],18)
    # 16
    s=new('Trade-offs: phù hợp đồ án không đồng nghĩa production',['8.2. Trade-offs của thiết kế','8.3. Hạn chế, vấn đề chưa giải quyết và đe dọa tính hợp lệ'],'Cầnnhấnmạnhnguồnbấtbiến,fullbatchvàdrivercollectlàgiảđịnh. Metadatavalidationđượcsửanghiêmkhôngtạodistributedtransaction. Tínhhợplệbênngoàibịgiớihạnbởi1host/1dataset/ítruns. Pinversionkhônglàbuildbit-identicaltươnglai.')
    table(s,.7,2,11.95,4.15,['Lựa chọn','Lợi ích','Đánh đổi'],[['HDFS snapshot trước transform','Read-back, replay, kiểm toán','Thêm I/O; single-node không HA'],['Full batch · local[2]','Đơn giản và dễ tái hiện','Không incremental / scale-out'],['Verifier collect toàn bộ','Expected rõ cho tập nhỏ','Bộ nhớ tăng theo dữ liệu'],['Reject thay vì tự sửa','Không âm thầm đổi ý nghĩa','Cần xử lý nguồn sai có chủ đích']],[.28,.35,.37],19)
    # 17
    s=new('Kết luận theo RQ và hướng phát triển có ưu tiên',['9.1. Kết luận','9.2. Hướng phát triển có thứ tự ưu tiên'],'RQ1đạttheogiátrịtrongnguồnbấtbiến,RQ2đạtcáctìnhhuốngđãkiểm,RQ3clonecùnghost. Khôngnóimọilỗikhôngcòn. Hướngtiếptheo:kiểmmáythànhviênkhác,thiếtkếbenchmarknhiềulặpcóbaseline,nếunguồnghiđồngthờithìcầnversioning/coordination. Khôngnhậnnhữnghướngđólàđãtriểnkhai.')
    for x,title,body in [(.7,'Đã kiểm chứng','Bảo toàn dữ liệu\nLỗi không báo success giả\nRun lặp + clone cùng host'),(6.8,'Chưa được suy rộng','Production availability\nSnapshot xuyên DB\nƯu thế tốc độ / cluster')]:
        card(s,x,2,5.8,3.65,'container' if x<1 else 'card');text(s,x+.25,2.35,5.25,.6,title,27,'primary',True);text(s,x+.25,3.3,5.25,2.0,body,25)
    text(s,.85,6.05,11.9,.5,'Ưu tiên: kiểm host khác → thiết kế đo hiệu năng → versioning nếu nguồn cập nhật',18,'muted')
    # 18
    s=new('Demo: nguồn thật → run mới → kết quả đã đối chiếu',['6.3. Evaluation Metrics và điều kiện tái lập','7.3. Quan sát thời gian và tính lặp lại'],'ChọnIDmớichưatồntại,upDBtrước,khôngseedlạinguồncódữliệu. Trìnhbàymetricsverificationvàphim1076. Nếulivelỗiphảinóilỗi,vàmởevidenceđãlưuvớinhãnrõkhônggiảlàrunmới. ReproductioncócacheDocker,cùngLinuxhostkhôngđạidiệncáchệđiềuhànhkhác.')
    for y,num,title,sub in [(2,'01','Nguồn và điều kiện','Hai DB healthy · read-only · ID chưa dùng'),(3.35,'02','Ingest và verify','./project.sh run --dataset movielens --run-id demo-moi'),(4.7,'03','Kiểm report / metrics','./project.sh verify --run-id demo-moi  ·  phim 1076: NULL')]:
        card(s,.8,y,11.7,1.05);text(s,1.02,y+.2,.65,.55,num,24,'primary',True);text(s,1.95,y+.12,4.1,.55,title,23,'text',True);text(s,6,y+.2,6.2,.6,sub,17)
    # 19–20 real bibliography, notes retain URLs and source details.
    for offset in range(0,len(refs),6):
        subset=refs[offset:offset+6]
        s=new('Tài liệu tham khảo'+(' — tiếp' if offset else ''),['10. References'],'Cácnguồndướiđâythựcsựđượctríchtrongbáocáo,toànvănhaibàibáovàprimarydocsđượcđọc. URLvàDOIlưutrongnotesvàbáocáo;khôngdùngbenchmarkSparkpaperlàmresultsđồán.\n\n'+'\n'.join(f"[{r['id']}] {r['title']}: {r['url']}" for r in subset),source='Danh mục đầy đủ, DOI và ngày truy cập: báo cáo chương 10.')
        for j,r in enumerate(subset):
            y=1.95+j*.75
            authors=r['authors'];author=(authors[0]+' et al.') if len(authors)>2 else ' & '.join(authors)
            text(s,.8,y,11.8,.65,f"[{r['id']}] {author} ({r.get('year') or 'n.d.'}). {r['title']}.",16)
    OUT.mkdir(parents=True,exist_ok=True);prs.save(OUT/'ThuyetTrinh.pptx')
    metadata={'accepted_run_id':accepted['accepted_run_id'],'report_source':'docs/report/BaoCao.md','report_chapters':report['report_chapters'],'style':'Material-inspired 3 light; Roboto; surface/container/on-surface/primary roles; editable data tables and charts','slides':manifest}
    (OUT/'build-metadata.json').write_text(json.dumps(metadata,ensure_ascii=False,indent=2)+'\n')
    (OUT/'outline.md').write_text('\n\n'.join(f"# {i}. {item['title']}\n\nBáo cáo: {', '.join(item['report_sections'])}." for i,item in enumerate(manifest,1))+'\n')
    print(json.dumps({'slides':len(manifest),'editable_charts':sum(bool(x['chart_values']) for x in manifest),'path':str(OUT/'ThuyetTrinh.pptx')},ensure_ascii=False))
if __name__=='__main__':build()
