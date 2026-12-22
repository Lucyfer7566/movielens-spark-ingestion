"""Validate academic structure/content against evidence; visual review is a separate recorded gate."""
from pathlib import Path
import argparse
import json
import hashlib
import re
import subprocess
import unicodedata
from docx import Document
from pypdf import PdfReader
from pptx import Presentation
import pdfplumber
ROOT=Path(__file__).resolve().parents[2]
CHAPTERS=['Introduction','Related Works & Theoretical Background','Data','System Design & Architecture','Methodology & Implementation','Testing & Experimental Setup','Results & Analysis','Critical Discussion','Conclusion & Future Work','References']
def load(p):return json.loads((ROOT/p).read_text())
def compact(text):return re.sub(r'\s+','',unicodedata.normalize('NFC',text).replace('\u00ad','')).casefold()
def validate_hdfs_architecture_text(text):
    flattened=compact(text)
    required=['hdfs://namenode:9000/bda501','raw/movies','raw/ratings','đọc lại các snapshot','report canonical']
    missing=[value for value in required if compact(value) not in flattened]
    if missing:raise AssertionError('HDFS architecture description incomplete: '+', '.join(missing))
    return True
def pdf_text(path):return subprocess.check_output(['pdftotext','-layout',str(path),'-'],text=True)
def validate_report():
    doc=Document(ROOT/'docs/report/BaoCao.docx');pdfpath=ROOT/'docs/report/BaoCao.pdf';pdf=PdfReader(pdfpath);text=pdf_text(pdfpath)
    body='\n'.join(p.text for p in doc.paragraphs)+'\n'+'\n'.join(c.text for t in doc.tables for r in t.rows for c in r.cells)
    body='\\n'.join(p.text for p in doc.paragraphs)+'\\n'+'\\n'.join(c.text for t in doc.tables for r in t.rows for c in r.cells)
    validate_hdfs_architecture_text(body)
    validate_hdfs_architecture_text(text)
    headings=[p.text for p in doc.paragraphs if p.style.name=='Heading 1']
    expected=[f'{i}. {name}' for i,name in enumerate(CHAPTERS,1)]
    if headings!=expected:raise AssertionError(('10 chapter structure',headings))
    team=load('docs/team.json')['members'];e=load('docs/evidence/accepted-run.json');build=load('docs/report/build-metadata.json')
    for member in team:
        for value in [member['name'],member['student_id']]:
            assert compact(value) in compact(body) and compact(value) in compact(text),('member missing',value)
    instructor=load('docs/team.json').get('instructor')
    if instructor:
        assert compact(instructor) in compact(body) and compact(instructor) in compact(text),'instructor missing from report'
    for value in [e['accepted_run_id'],e['repeat_run_id'],e['code_commit'][:12]]:
        assert compact(value) in compact(body) and compact(value) in compact(text),('provenance missing',value)
    assert '[CẦN ĐIỀN]' not in body,'Administrative identity placeholders remain'
    assert len(doc.inline_shapes)==len(build['figures']) and len(build['figures'])>=6
    assert len(build['tables'])>=10
    # Verify every table cell, including full names, is preserved in the exported PDF.
    normalized=compact(text)
    with pdfplumber.open(pdfpath) as extracted:
        pdf_tables=[[[compact(c or '') for c in row] for row in table] for page in extracted.pages for table in page.extract_tables()]
    doc_tables=[[[compact(c.text) for c in row.cells] for row in table.rows] for table in doc.tables]
    assert pdf_tables==doc_tables, 'DOCX/PDF table matrices differ (rows, columns or cell values)'
    contents='\n'.join(p.extract_text() or '' for p in pdf.pages[:7])
    assert 'Cập nhật mục lục trong Word' not in text,'TOC fields not refreshed'
    assert compact('MỤC LỤC') in compact(text) and compact('DANH MỤC HÌNH') in compact(text) and compact('DANH MỤC BẢNG') in compact(text)
    md=(ROOT/'docs/report/BaoCao.md').read_text();body_md=md.split('# 10. References')[0]
    citations=set(int(n) for n in re.findall(r'\[(\d+)\]',body_md));refs=set(build['references'])
    assert citations==refs,('unused or unknown reference',citations,refs)
    for caption in build['tables']:
        assert compact(caption) in normalized,('table caption missing',caption)
    return {'status':'passed','chapter_count':10,'report_pages':len(pdf.pages),'figures':len(build['figures']),'tables':len(build['tables']),'reference_count':len(refs),'toc_fields_refreshed':True,'docx_pdf_table_cells':'all compared','accepted_run_id':e['accepted_run_id'],'team_student_ids':[m['student_id'] for m in team],'visual_review':'not inferred by this script; see academic-revision/visual-review.json'}
def validate_slides():
    meta=load('docs/slides/build-metadata.json');prs=Presentation(ROOT/'docs/slides/ThuyetTrinh.pptx');pdf=PdfReader(ROOT/'docs/slides/ThuyetTrinh.pdf');text=pdf_text(ROOT/'docs/slides/ThuyetTrinh.pdf')
    assert len(prs.slides)==len(meta['slides'])==len(pdf.pages)
    report_blocks={block.strip() for block in (ROOT/'docs/report/BaoCao.md').read_text().split('\n\n')}
    tables=charts=0
    extracted_pdf=pdfplumber.open(ROOT/'docs/slides/ThuyetTrinh.pdf')
    for i,(slide,expected) in enumerate(zip(prs.slides,meta['slides']),1):
        alltext='\n'.join(shape.text for shape in slide.shapes if shape.has_text_frame)
        alltext+='\n'+'\n'.join(c.text for sh in slide.shapes if sh.has_table for row in sh.table.rows for c in row.cells)
        assert expected['title'] in alltext,('slide title missing',i)
        assert len(slide.notes_slide.notes_text_frame.text)>100,('notes missing',i)
        for section in expected['report_sections']:assert section in slide.notes_slide.notes_text_frame.text,('notes not traceable',i,section)
        for paragraph in slide.notes_slide.notes_text_frame.text.split('\n\n')[1:-1]:
            paragraph=paragraph.strip()
            if not paragraph:continue
            if paragraph.startswith('(Trích nguyên đoạn;'):assert paragraph.endswith('trong báo cáo.)'),('incomplete excerpt notice',i)
            else:assert paragraph in report_blocks,('notes split or changed a source paragraph',i,paragraph[-80:])
        for claim in expected.get('required_text',[]):assert compact(str(claim)) in compact(alltext),('slide data mismatch',i,claim)
        for shape in slide.shapes:
            assert shape.left>=0 and shape.top>=0 and shape.left+shape.width<=prs.slide_width+1000 and shape.top+shape.height<=prs.slide_height+1000,('shape bounds',i)
            if shape.has_table:
                tables+=1
                page=extracted_pdf.pages[i-1];sx=page.width/prs.slide_width;sy=page.height/prs.slide_height
                y=shape.top
                for row in shape.table.rows:
                    x=shape.left
                    for col,c in zip(shape.table.columns,row.cells):
                        cell_text=page.crop((x*sx,y*sy,(x+col.width)*sx,(y+row.height)*sy)).extract_text() or ''
                        assert compact(c.text)==compact(cell_text),('slide table PDF cell mismatch',i,c.text,cell_text)
                        x+=col.width
                    y+=row.height
            if shape.has_chart:
                charts+=1
                actual=[list(series.values) for series in shape.chart.series]
                assert actual==expected['chart_values'],('chart values differ',i,actual)
    extracted_pdf.close()
    assert tables>=3 and charts>=2,('not enough real data tables/charts',tables,charts)
    assert meta['accepted_run_id']==load('docs/evidence/accepted-run.json')['accepted_run_id']
    return {'status':'passed','slide_count':len(prs.slides),'editable_tables':tables,'editable_charts':charts,'style':meta['style'],'accepted_run_id':meta['accepted_run_id'],'notes_traceable_to_report':True,'visual_review':'separate manual raster review required'}
def main():
    p=argparse.ArgumentParser();p.add_argument('--report-only',action='store_true');a=p.parse_args()
    summary={'report':validate_report()}
    if not a.report_only:summary['slides']=validate_slides()
    summary['artifact_sha256']={str(path.relative_to(ROOT)):hashlib.sha256(path.read_bytes()).hexdigest() for path in [ROOT/'docs/report/BaoCao.docx',ROOT/'docs/report/BaoCao.pdf']+([] if a.report_only else [ROOT/'docs/slides/ThuyetTrinh.pptx',ROOT/'docs/slides/ThuyetTrinh.pdf'])}
    target=ROOT/'docs/evidence/academic-revision/documents.json';target.write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n');print(json.dumps(summary,ensure_ascii=False,indent=2))
if __name__=='__main__':main()
