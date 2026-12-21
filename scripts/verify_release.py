"""Fail closed on current evidence, document identity and separately recorded visual review."""
import hashlib
import json
import stat
import subprocess
from pathlib import Path
from collect_evidence import collect
ROOT=Path(__file__).resolve().parents[1]
def load(p):return json.loads((ROOT/p).read_text())
def digest(p):return hashlib.sha256((ROOT/p).read_bytes()).hexdigest()
def main():
    a=load('docs/evidence/accepted-run.json');assert a['status']=='passed'
    # Recheck live small report values and bindings; never infer old image identity from current tag.
    checked=collect(ROOT,a['accepted_run_id'],a['repeat_run_id'])
    assert checked==a,'accepted evidence changed; rebuild documents against selected evidence'
    f=load('docs/evidence/fixture/test-summary.json')
    assert f['secret_scan']=='passed'
    assert {c['case'] for c in f['database_down_tests']}=={'mysql stopped','mongo stopped'}
    assert all(c['status']=='passed' and c['exit_code']!=0 for c in f['database_down_tests'])
    assert len(f['test_results'])==3 and all(t['passed']>0 for t in f['test_results'])
    assert '1 passed' in (ROOT/'docs/evidence/fixture/partial-seed-final.log').read_text()
    r=load('docs/evidence/reproducibility.json');assert r['status']=='passed' and r['code_commit']==a['code_commit'] and r['compared_report_rows']==a['compared_report_rows']
    d=load('docs/evidence/academic-revision/documents.json')
    assert d['report']['status']==d['slides']['status']=='passed'
    assert d['report']['chapter_count']==10
    assert d['report']['accepted_run_id']==d['slides']['accepted_run_id']==a['accepted_run_id']
    artifacts=['docs/report/BaoCao.docx','docs/report/BaoCao.pdf','docs/slides/ThuyetTrinh.pptx','docs/slides/ThuyetTrinh.pdf']
    assert set(d['artifact_sha256'])==set(artifacts)
    assert all(digest(p)==d['artifact_sha256'][p] for p in artifacts),'stale document readback'
    visual=load('docs/evidence/academic-revision/visual-review.json')
    assert visual['status']=='passed' and visual['unresolved_issues']==[]
    assert visual['report_pages_reviewed']==list(range(1,d['report']['report_pages']+1))
    assert visual['slides_reviewed']==list(range(1,d['slides']['slide_count']+1))
    assert all(visual['artifact_sha256'].get(p)==digest(p) for p in artifacts if p.endswith('.pdf')),'stale visual review'
    demo=load('docs/evidence/demo/verification.json');assert demo['status']=='passed' and demo['runtime_provenance']['package_sha256']==a['package_sha256']
    assert stat.S_IMODE((ROOT/'.env').stat().st_mode)==0o600
    assert load('docs/evidence/git-hygiene.json')['status']=='passed'
    subprocess.run(['git','diff','--check'],cwd=ROOT,check=True)
    summary={'status':'passed','accepted_run_id':a['accepted_run_id'],'logic_commit':a['code_commit'],'runtime_image_id':a['runtime_image_id'],'suite_passes':sum(t['passed'] for t in f['test_results']),'suite_skipped':sum(t['skipped'] for t in f['test_results']),'partial_seed_separate':'1 passed','report_pages':d['report']['report_pages'],'slides':d['slides']['slide_count'],'report_chapters':10,'figures':d['report']['figures'],'tables':d['report']['tables'],'slide_charts':d['slides']['editable_charts'],'repro_namespace':r['namespace'],'demo_run_id':demo['run_id'],'review':'A1–A7 addressed; runtime/schema/type/lifecycle regression gates and current acceptance; visual review bound to PDFs','scope':'same Linux host, immutable demo sources; no cross-DB transaction, benchmark or other-host claim; rubric not supplied; public publication is recorded separately'}
    (ROOT/'docs/evidence/release-summary.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(summary,ensure_ascii=False,indent=2))
if __name__=='__main__':main()
