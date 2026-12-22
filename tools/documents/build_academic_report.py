"""Academic Word builder: semantic Markdown + evidence + member data, no fixed page count."""
from pathlib import Path
import argparse
import json
import re
from docx import Document
from docx.shared import Cm, Pt, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.style import WD_STYLE_TYPE
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
ROOT=Path(__file__).resolve().parents[2]
OUT=ROOT/'docs/report'

def load(path):return json.loads((ROOT/path).read_text(encoding='utf-8'))
def number(n,digits=0):
    text=f'{n:,.{digits}f}';return text.replace(',','X').replace('.',',').replace('X','.')
def hdfs_template_values(metrics):
    provenance=metrics.get('runtime',{}).get('provenance',{})
    run_uri=metrics.get('hdfs_run_uri')
    server_image=provenance.get('hdfs_server_image_ref')
    client_version=provenance.get('hadoop_client_version')
    server_version_match=re.search(r':([^/:@]+)@sha256:[0-9a-f]{64}$',server_image) if isinstance(server_image,str) else None
    if (not isinstance(run_uri,str) or not run_uri.startswith('hdfs://namenode:9000/bda501/')
        or not isinstance(server_image,str) or not re.fullmatch(r'.+@sha256:[0-9a-f]{64}',server_image)
        or server_version_match is None or not isinstance(client_version,str) or not client_version):
        raise ValueError('HDFS run provenance is incomplete')
    base_uri='hdfs://namenode:9000/bda501/'
    run_relative=run_uri[len(base_uri):].rstrip('/')+'/'
    server_tag=server_image.split('@',1)[0]
    return {'hdfs_run_uri':run_uri,'hdfs_base_uri':base_uri,'hdfs_run_relative':run_relative,'hdfs_server_image':server_image,'hdfs_server_tag':server_tag,'hdfs_server_version':server_version_match.group(1),'hadoop_client_version':client_version}
def font(run,size=13,bold=None,italic=None):
    run.font.name='Tinos';run.font.size=Pt(size)
    if bold is not None:run.bold=bold
    if italic is not None:run.italic=italic

def add_field(paragraph,instruction):
    run=paragraph.add_run();begin=OxmlElement('w:fldChar');begin.set(qn('w:fldCharType'),'begin');run._r.append(begin)
    r=paragraph.add_run();code=OxmlElement('w:instrText');code.set(qn('xml:space'),'preserve');code.text=instruction;r._r.append(code)
    r=paragraph.add_run();sep=OxmlElement('w:fldChar');sep.set(qn('w:fldCharType'),'separate');r._r.append(sep)
    paragraph.add_run('1' if instruction == 'PAGE' else 'Cập nhật mục lục trong Word/LibreOffice.')
    r=paragraph.add_run();end=OxmlElement('w:fldChar');end.set(qn('w:fldCharType'),'end');r._r.append(end)

def build():
    accepted=load('docs/evidence/accepted-run.json');analysis=load('docs/evidence/academic-revision/analysis.json');host=load('docs/evidence/academic-revision/host.json');team=load('docs/team.json')
    refs=load('docs/sources/academic-references.json');refs=refs.get('sources',[]) if isinstance(refs,dict) else refs
    template=(OUT/'report-template.md').read_text(encoding='utf-8')
    used=set(re.findall(r'\[@([A-Z0-9_]+)\]',template))
    refs=[r for r in refs if r['key'] in used]
    ids={r['key']:r['id'] for r in refs}
    citations=[]
    for r in sorted(refs,key=lambda x:x['id']):
        authors=r.get('authors','');authors=', '.join(authors) if isinstance(authors,list) else authors
        item=f"[{r['id']}] {authors}. {r['title']}. {r.get('year') or 'n.d.'}"
        if r.get('venue'):item+=f". {r['venue']}"
        if r.get('doi'):item+=f". DOI: {r['doi']}"
        item+=f". {r['url']} (truy cập {r.get('accessed','2026-12-21')})."
        citations.append(item)
    verification=load('docs/evidence/'+accepted['accepted_run_id']+'/verification.json')
    observed=load('docs/evidence/'+accepted['accepted_run_id']+'/metrics.json')
    reproduction=load('docs/evidence/reproducibility.json')
    assert analysis['accepted_run_id']==observed['run_id']==verification['run_id']==accepted['accepted_run_id']
    assert observed['status']=='success' and verification['status']=='passed'
    assert observed['movies_rows']==verification['checked_movies']==observed['report_rows']
    assert observed['ratings_rows']==verification['total_ratings']==observed['total_rating_count']
    assert reproduction['status']=='passed' and reproduction['code_commit']==accepted['code_commit']
    assert '1 passed' in (ROOT/'docs/evidence/fixture/partial-seed-final.log').read_text()
    samples={r['movie_id']:r for r in verification['sample_movies']}
    profile=analysis['ratings_per_movie'];mode=max(analysis['rating_distribution'],key=lambda x:x['count'])
    tests=load('docs/evidence/fixture/test-summary.json')['test_results']
    values={k:number(analysis[k]) for k in ['movies_rows','ratings_rows','distinct_users','rated_movies','unrated_movies']}
    values.update(accepted_run_id=accepted['accepted_run_id'],repeat_run_id=accepted['repeat_run_id'],logic_commit=accepted['code_commit'][:12],coverage_percent=number(analysis['coverage_percent'],3),median_count=number(profile['median']),mean_count=number(profile['mean'],2),modal_rating=number(mode['rating'],1),modal_rating_count=number(mode['count']),count_distribution=' / '.join([number(profile['mean'],2),number(profile['median']),number(profile['p90']),number(profile['max'])]),timestamp_span=analysis['rating_timestamp_min_utc'][:10]+' đến '+analysis['rating_timestamp_max_utc'][:10]+' (UTC)',cpu_model=host['cpu_model'],cpu_logical=str(host['cpu_logical']),memory_gib=number(host['mem_total_kib']/1024**2,2),architecture=host['architecture'],kernel=host['kernel'],docker_version=host['docker'],compose_version=host['compose'],unit_passed=str(tests[0]['passed']),integration_passed=str(tests[1]['passed']),e2e_passed=str(tests[2]['passed']),skipped=str(sum(t['skipped'] for t in tests)),run1_seconds=number(analysis['run_observations'][0]['elapsed_seconds'],3),run2_seconds=number(analysis['run_observations'][1]['elapsed_seconds'],3),references='\n\n'.join(citations))
    values.update(observed_movies=number(observed['movies_rows']),observed_report_rows=number(verification['checked_movies']),observed_ratings=number(observed['ratings_rows']),observed_total_ratings=number(verification['total_ratings']),observed_users=number(observed['distinct_users']),observed_unrated=number(verification['unrated_movies']),runtime_python=observed['runtime']['python'],runtime_java=observed['runtime']['java'],runtime_spark=observed['runtime']['spark'],runtime_mysql=verification['database_versions']['mysql'],runtime_mongo=verification['database_versions']['mongodb'])
    values.update(hdfs_template_values(observed))
    values['sample_report_rows']='\n'.join(f"| {i} / {samples[i]['title']} | {samples[i]['rating_count']} | {number(samples[i]['avg_rating'],10) if samples[i]['avg_rating'] is not None else 'NULL'} |" for i in [1,2,1076])
    text=(OUT/'report-template.md').read_text(encoding='utf-8')
    for k,v in values.items():text=text.replace('{{'+k+'}}',v)
    def cite(m):
        key=m.group(1)
        if key not in ids:raise ValueError('Missing primary source for '+key)
        return '['+str(ids[key])+']'
    text=re.sub(r'\[@([A-Z0-9_]+)\]',cite,text)
    if re.search(r'\{\{.+?\}\}',text):raise ValueError('Unresolved evidence token')
    (OUT/'BaoCao.md').write_text(text,encoding='utf-8')
    doc=Document();sec=doc.sections[0];sec.different_first_page_header_footer=True;sec.page_width=Cm(21);sec.page_height=Cm(29.7);sec.left_margin=Cm(3);sec.right_margin=Cm(2);sec.top_margin=Cm(2.5);sec.bottom_margin=Cm(2.5)
    style=doc.styles['Normal'];style.font.name='Tinos';style.font.size=Pt(13);style.paragraph_format.line_spacing=1.5;style.paragraph_format.space_after=Pt(6);style.paragraph_format.first_line_indent=Cm(.8);style.paragraph_format.alignment=WD_ALIGN_PARAGRAPH.JUSTIFY
    for level,size in [(1,16),(2,14),(3,13)]:
        s=doc.styles['Heading '+str(level)];s.font.name='Tinos';s.font.size=Pt(size);s.font.bold=True;s.font.color.rgb=RGBColor.from_string('111111');s.paragraph_format.first_line_indent=Cm(0);s.paragraph_format.line_spacing=1.15;s.paragraph_format.space_before=Pt(14);s.paragraph_format.space_after=Pt(8)
        if level==1:s.paragraph_format.page_break_before=True
    for toc_name in ['TOC 1','TOC 2']:
        if toc_name not in doc.styles:doc.styles.add_style(toc_name,WD_STYLE_TYPE.PARAGRAPH)
        toc=doc.styles[toc_name];toc.font.name='Tinos';toc.font.size=Pt(11);toc.paragraph_format.line_spacing=1.05;toc.paragraph_format.space_after=Pt(4);toc.paragraph_format.first_line_indent=Cm(0)
    for name in ['FrontHeading','FigureCaption','TableCaption','Reference']:
        if name not in doc.styles:doc.styles.add_style(name,WD_STYLE_TYPE.PARAGRAPH)
        s=doc.styles[name];s.base_style=style;s.font.name='Tinos';s.paragraph_format.first_line_indent=Cm(0);s.paragraph_format.line_spacing=1.1
    doc.styles['FrontHeading'].font.size=Pt(16);doc.styles['FrontHeading'].font.bold=True;doc.styles['FrontHeading'].paragraph_format.alignment=WD_ALIGN_PARAGRAPH.CENTER
    for name in ['FigureCaption','TableCaption']:
        doc.styles[name].font.size=Pt(11);doc.styles[name].paragraph_format.alignment=WD_ALIGN_PARAGRAPH.CENTER;doc.styles[name].paragraph_format.keep_with_next=True
    doc.styles['FigureCaption'].font.italic=True;doc.styles['Reference'].font.size=Pt(11);doc.styles['Reference'].paragraph_format.alignment=WD_ALIGN_PARAGRAPH.LEFT
    # Cover: only names/IDs supplied by user, no inferred institution or responsibilities.
    for value,size,bold in [('HỌC PHẦN BDA501',17,True),('BÁO CÁO ĐỒ ÁN',20,True),('INGEST DATA FROM MYSQL,\nMONGODB TO SPARK',20,True),('MovieLens ml-latest-small',15,False)]:
        p=doc.add_paragraph();p.alignment=WD_ALIGN_PARAGRAPH.CENTER;p.paragraph_format.first_line_indent=Cm(0);p.paragraph_format.space_before=Pt(16)
        font(p.add_run(value),size,bold)
    p=doc.add_paragraph('Nhóm thực hiện');p.alignment=WD_ALIGN_PARAGRAPH.CENTER;p.paragraph_format.first_line_indent=Cm(0)
    t=doc.add_table(rows=1,cols=2);t.style='Table Grid';t.rows[0].cells[0].text='Họ và tên';t.rows[0].cells[1].text='Mã học viên'
    for m in team['members']:
        c=t.add_row().cells;c[0].text=m['name'];c[1].text=m['student_id']
    p=doc.add_paragraph('Giảng viên: '+(team.get('instructor') or 'chưa được cung cấp'));p.alignment=WD_ALIGN_PARAGRAPH.CENTER;p.paragraph_format.first_line_indent=Cm(0)
    p=doc.add_paragraph('Tháng 12 năm 2026');p.alignment=WD_ALIGN_PARAGRAPH.CENTER;p.paragraph_format.first_line_indent=Cm(0)
    # Abstract/front matter are not extra numbered chapters.
    doc.add_page_break();doc.add_paragraph('TÓM TẮT',style='FrontHeading')
    abstract=f"Đồ án nghiên cứu tính đúng và khả năng tái lập của ingestion batch từ hai hệ nguồn mô phỏng MySQL/MongoDB vào Spark. Danh mục phim và lượt chấm MovieLens được đưa vào các nguồn có phân quyền riêng; pipeline đọc trực tiếp bằng JDBC/Mongo connector, kiểm hợp đồng, lưu snapshot Parquet và tạo báo cáo một dòng cho mỗi phim bằng group aggregation và LEFT JOIN. Phương pháp đánh giá kết hợp bất biến số lượng, so nội dung độc lập, negative tests và chạy lại từ clone sạch cùng host. Trên bản dữ liệu định danh bằng manifest, report có {values['movies_rows']} phim, bảo toàn {values['ratings_rows']} lượt chấm và giữ {values['unrated_movies']} phim chưa chấm với avg NULL. Phép kiểm ngoài pipeline so toàn bộ CSV–DB–Parquet/report; các run cùng nguồn tương đương theo giá trị. Kết quả không chứng minh ưu thế hiệu năng hoặc tính nhất quán giao dịch xuyên DB. Thảo luận phân tích các đánh đổi snapshot, validation, local execution và driver-side verification, đồng thời công khai các giới hạn thực nghiệm."
    doc.add_paragraph(abstract);doc.add_paragraph('Từ khóa: data ingestion; Spark SQL; MySQL; MongoDB; schema validation; reproducibility.').paragraph_format.first_line_indent=Cm(0)
    doc.add_page_break();doc.add_paragraph('MỤC LỤC',style='FrontHeading');add_field(doc.add_paragraph(),r'TOC \o "1-2" \h \z \u')
    doc.add_page_break();doc.add_paragraph('DANH MỤC HÌNH',style='FrontHeading');add_field(doc.add_paragraph(),r'TOC \t "FigureCaption,1" \h \z')
    doc.add_paragraph('DANH MỤC BẢNG',style='FrontHeading');add_field(doc.add_paragraph(),r'TOC \t "TableCaption,1" \h \z')
    lines=text.splitlines();i=0;figures=[];tables=[]
    while i<len(lines):
        line=lines[i].strip()
        if not line:i+=1;continue
        if line.startswith('# '):doc.add_heading(line[2:],1)
        elif line.startswith('## '):doc.add_heading(line[3:],2)
        elif line.startswith('### '):doc.add_heading(line[4:],3)
        elif line.startswith('!['):
            path=re.search(r'\]\((.*?)\)',line).group(1)
            p=doc.add_paragraph();p.paragraph_format.first_line_indent=Cm(0);p.alignment=WD_ALIGN_PARAGRAPH.CENTER;p.paragraph_format.keep_with_next=True
            p.add_run().add_picture(str((OUT/path).resolve()),width=Cm(15.5))
            figures.append(path)
        elif line.startswith('Hình '):
            p=doc.add_paragraph(line,style='FigureCaption');p.paragraph_format.keep_with_next=False
        elif re.match(r'^Bảng \d+\.\d+\.',line):doc.add_paragraph(line,style='TableCaption');tables.append(line)
        elif line.startswith('|'):
            rows=[]
            while i<len(lines) and lines[i].strip().startswith('|'):
                cells=[c.strip() for c in lines[i].strip().strip('|').split('|')]
                if not all(set(c)<=set('-: ') for c in cells):rows.append(cells)
                i+=1
            table=doc.add_table(rows=0,cols=len(rows[0]));table.style='Table Grid';table.autofit=False
            width=15.7/len(rows[0])
            for idx,row in enumerate(rows):
                cells=table.add_row().cells
                for c,value in zip(cells,row):
                    c.width=Cm(width);c.text=value
                    for p in c.paragraphs:
                        p.paragraph_format.first_line_indent=Cm(0);p.paragraph_format.alignment=WD_ALIGN_PARAGRAPH.LEFT;p.paragraph_format.line_spacing=1.05;p.paragraph_format.space_after=Pt(5);p.paragraph_format.keep_with_next=idx<len(rows)-1
                        for r in p.runs:font(r,11,bold=idx==0)
                    if idx==0:
                        shading=OxmlElement('w:shd');shading.set(qn('w:fill'),'EAECEF');c._tc.get_or_add_tcPr().append(shading)
                tr=table.rows[-1]._tr.get_or_add_trPr();tr.append(OxmlElement('w:cantSplit'))
                if idx==0:tr.append(OxmlElement('w:tblHeader'))
            doc.add_paragraph().paragraph_format.space_after=Pt(1)
            continue
        elif line.startswith('$$'):
            p=doc.add_paragraph(line.strip('$').strip());p.alignment=WD_ALIGN_PARAGRAPH.CENTER;p.paragraph_format.first_line_indent=Cm(0);p.paragraph_format.line_spacing=1.0
            for r in p.runs:font(r,12,italic=True)
        elif re.match(r'^\[\d+\]',line):doc.add_paragraph(line,style='Reference')
        else:doc.add_paragraph(line)
        i+=1
    # Footer fields are filled by LibreOffice; no hardcoded page count.
    p=sec.footer.paragraphs[0];p.alignment=WD_ALIGN_PARAGRAPH.CENTER;p.paragraph_format.first_line_indent=Cm(0)
    p.add_run('BDA501  |  ');add_field(p,'PAGE')
    doc.core_properties.title='Ingest data from MySQL, MongoDB to Spark';doc.core_properties.subject='BDA501 — Academic report';doc.core_properties.author='; '.join(m['name'] for m in team['members'])
    doc.save(OUT/'BaoCao.docx')
    metadata={'report_chapters':[l[2:] for l in lines if l.startswith('# ')],'figures':figures,'tables':tables,'accepted_run_id':accepted['accepted_run_id'],'team':[m['student_id'] for m in team['members']],'references':[r['id'] for r in refs],'report_body_font':'Tinos 13 pt; serif metric-compatible Times family','line_spacing':1.5,'note':'PDF and TOC must be generated/updated by export_office.py via LibreOffice, not by a separate PDF composition.'}
    (OUT/'build-metadata.json').write_text(json.dumps(metadata,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({'docx':str(OUT/'BaoCao.docx'),'chapters':len(metadata['report_chapters']),'figures':len(figures),'tables':len(tables)},ensure_ascii=False))

if __name__=='__main__':build()
