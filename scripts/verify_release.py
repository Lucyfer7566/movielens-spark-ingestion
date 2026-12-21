"""Verify the final small evidence bundle without trusting declared task totals."""
import json
import stat
import subprocess
from pathlib import Path
import zipfile
ROOT=Path(__file__).resolve().parents[1]
def load(path):return json.loads((ROOT/path).read_text())
a=load('docs/evidence/accepted-run.json')
assert a['status']=='passed'
assert a['accepted_run_id']=='movielens-final-01' and a['repeat_run_id']=='movielens-final-02'
for rid in [a['accepted_run_id'],a['repeat_run_id']]:
    m=load(f'docs/evidence/{rid}/metrics.json');v=load(f'docs/evidence/{rid}/verification.json')
    assert m['status']=='success' and v['status']=='passed'
    assert m['run_id']==rid and v['run_id']==rid
    assert (m['movies_rows'],m['ratings_rows'],m['distinct_users'],m['unrated_movies'])==(9742,100836,610,18)
    assert m['report_rows']==9742 and m['total_rating_count']==100836
    assert m['source_manifest_id']==v['source_manifest_id']
    assert v['checked_movies']==9742 and v['raw_comparison']=='all CSV–DB–Parquet values'
f=load('docs/evidence/fixture/test-summary.json')
assert f['secret_scan']=='passed' and len(f['database_down_tests'])==2
assert f['test_results']==[{'passed':63,'skipped':0},{'passed':5,'skipped':1},{'passed':4,'skipped':0}]
assert '1 passed' in (ROOT/'docs/evidence/fixture/partial-seed-final.log').read_text()
r=load('docs/evidence/reproducibility.json');assert r['status']=='passed' and r['namespace']=='bda501-repro-final'
d=load('docs/evidence/documents.json');assert d['accepted_run_id']==a['accepted_run_id'] and d['report_pages']==9 and d['slide_count']==10
assert load('docs/evidence/demo/verification.json')['run_id']=='demo-final-01'
assert stat.S_IMODE((ROOT/'.env').stat().st_mode)==0o600
for path in ['docs/report/BaoCao.docx','docs/slides/ThuyetTrinh.pptx']:
    with zipfile.ZipFile(ROOT/path) as z:
        text=b'\n'.join(z.read(n) for n in z.namelist() if n.endswith('.xml')).decode('utf-8')
        assert a['accepted_run_id'] in text
        assert 'movielens-05' not in text
assert load('docs/evidence/git-hygiene.json')['status']=='passed'
subprocess.run(['git','diff','--check'],cwd=ROOT,check=True)
summary={'status':'passed','accepted_run_id':a['accepted_run_id'],'logic_commit':a['code_commit'],'suite_passes':sum(t['passed'] for t in f['test_results']),'suite_skipped':sum(t['skipped'] for t in f['test_results']),'partial_seed_separate':'1 passed','report_pages':9,'slides':10,'review':'3 Important reproduced RED→GREEN; no Critical; 1 metadata-hardening Minor deferred','repro_namespace':r['namespace'],'scope':'technical scope complete; names/student IDs/rubric and other-host checks remain user handoff items; no merge/push'}
(ROOT/'docs/evidence/release-summary.json').write_text(json.dumps(summary,indent=2)+'\n')
print(json.dumps(summary,indent=2))
