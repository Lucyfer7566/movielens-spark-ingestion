"""Compatibility entrypoint: semantic academic checks, no historical page/slide constants."""
import json
from verify_academic_documents import main,ROOT
if __name__=='__main__':
    main()
    checked=json.loads((ROOT/'docs/evidence/academic-revision/documents.json').read_text())
    result={'accepted_run_id':checked['report']['accepted_run_id'],'report_pages':checked['report']['report_pages'],'slide_count':checked['slides']['slide_count'],'report_docx_readback':'passed','report_pdf_readback':'passed','slides_pdf_readback':'passed','visual_review':'separate gate: academic-revision/visual-review.json','academic_checks':checked}
    (ROOT/'docs/evidence/documents.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
