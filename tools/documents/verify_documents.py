"""Read back Office and exported PDF artifacts and check accepted-run consistency."""
from pathlib import Path
import json
from docx import Document
from pypdf import PdfReader
from pptx import Presentation
ROOT=Path(__file__).resolve().parents[2]
doc=Document(ROOT/'docs/report/BaoCao.docx')
body='\n'.join(p.text for p in doc.paragraphs)+'\n'+'\n'.join(c.text for t in doc.tables for r in t.rows for c in r.cells)
pdf=PdfReader(ROOT/'docs/report/BaoCao.pdf');text='\n'.join(p.extract_text() for p in pdf.pages)
for value in ['movielens-final-01','9,742','100,836','610','18','1. Lý do','2. Dữ liệu','3. Kiến trúc','4. Quy trình','5. Thiết kế','6. Kết quả','7. Kết luận','[CẦN ĐIỀN]']:
    assert value in body,('docx',value)
    assert value in text,('pdf',value)
assert len(doc.inline_shapes)==1
summary={'report_docx_readback':'passed','report_pdf_readback':'passed','report_pages':len(pdf.pages),'accepted_run_id':'movielens-final-01','visual_review':'all pages rasterized; see local .superpowers/render/; reviewed separately'}
slide_path=ROOT/'docs/slides/ThuyetTrinh.pptx'
if slide_path.exists():
    prs=Presentation(slide_path);assert len(prs.slides)==10
    for i,s in enumerate(prs.slides,1):
        assert len(s.notes_slide.notes_text_frame.text)>120,('missing notes',i)
        for shape in s.shapes:
            assert shape.left>=0 and shape.top>=0
            assert shape.left+shape.width <= prs.slide_width+1000 and shape.top+shape.height<=prs.slide_height+1000
    slides_pdf=PdfReader(ROOT/'docs/slides/ThuyetTrinh.pdf');assert len(slides_pdf.pages)==10
    summary.update(slide_count=10,slide_notes='all 10 present',slides_pdf_readback='passed')
(ROOT/'docs/evidence/documents.json').write_text(json.dumps(summary,indent=2)+'\n')
print(json.dumps(summary,indent=2))
