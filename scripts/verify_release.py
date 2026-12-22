"""Fail closed on current evidence, document identity and separately recorded visual review."""
import hashlib
import json
import stat
import subprocess
from pathlib import Path
from collect_evidence import collect
ROOT=Path(__file__).resolve().parents[1]
EXPECTED_FAILURES={
    'mysql stopped/not-ready':('read_source_metadata','SourceReadError'),
    'mongo stopped/not-ready':('read_source_metadata','SourceReadError'),
    'namenode stopped/not-ready':('reserve_hdfs','IllegalArgumentException'),
    'datanode stopped/not-ready':('reserve_hdfs','Py4JJavaError'),
    'HDFS permission denied':('reserve_hdfs','Py4JJavaError'),
    'stale HDFS run path':('reserve_hdfs','HdfsPathExistsError'),
}
REQUIRED_REVIEW_FINDINGS={'datanode-negative-evidence','release-status-gating','release-review-snapshot-binding','release-summary-checklist-consistency'}
def load(p):return json.loads((ROOT/p).read_text())
def digest(p):return hashlib.sha256((ROOT/p).read_bytes()).hexdigest()
RELEASE_METADATA_PATHS={
    'docs/evidence/review-status.json',
    'docs/evidence/release-summary.json',
    'docs/release-checklist.md',
}
def reviewable_tree_fingerprint(base,head,tracked_diff,untracked_files):
    value=hashlib.sha256()
    for part in (base.encode(),head.encode(),tracked_diff):
        value.update(len(part).to_bytes(8,'big'));value.update(part)
    for path,content in sorted(untracked_files.items()):
        path_bytes=path.encode()
        value.update(len(path_bytes).to_bytes(8,'big'));value.update(path_bytes)
        value.update(len(content).to_bytes(8,'big'));value.update(content)
    return value.hexdigest()
def reviewable_tree_snapshot(root,base):
    root=Path(root)
    head=subprocess.check_output(['git','rev-parse','HEAD'],cwd=root,text=True).strip()
    subprocess.run(['git','merge-base','--is-ancestor',base,head],cwd=root,check=True)
    exclusions=[f':(exclude){path}' for path in sorted(RELEASE_METADATA_PATHS)]
    tracked_diff=subprocess.check_output(['git','diff','--binary',base,'--','.',*exclusions],cwd=root)
    names=subprocess.check_output(['git','ls-files','--others','--exclude-standard','-z'],cwd=root)
    untracked={}
    for name in names.decode().split('\0'):
        if name and name not in RELEASE_METADATA_PATHS:
            path=root/name
            if path.is_file():untracked[name]=path.read_bytes()
    return head,reviewable_tree_fingerprint(base,head,tracked_diff,untracked)
def validate_fixture_evidence(f,partial_seed_output):
    assert f['secret_scan']['status']=='passed'
    cases=f['negative_tests']
    assert len(cases)==len(EXPECTED_FAILURES) and {c['case'] for c in cases}==set(EXPECTED_FAILURES)
    for case in cases:
        expected_stage,expected_type=EXPECTED_FAILURES[case['case']]
        assert case['status']=='passed' and case['exit_code']!=0
        assert case['failure_stage']==expected_stage
        assert case['failure_type']==expected_type
    datanode=next(c for c in cases if c['case']=='datanode stopped/not-ready')
    assert 'could only be written to 0 of the 1 minReplication nodes' in datanode['failure_evidence']
    assert len(f['test_results'])==3 and all(t['passed']>0 for t in f['test_results'])
    assert 'sentinel survived Compose down/up' in f['hdfs_persistence'] and 'volumes retained' in f['hdfs_persistence']
    assert '1 passed' in partial_seed_output
    return {'passed':sum(t['passed'] for t in f['test_results']),'skipped':sum(t['skipped'] for t in f['test_results'])}
def validate_review_evidence(review,current_head,current_snapshot):
    assert review['status']=='complete'
    assert review['critical_open']==0
    findings={item['id']:item for item in review['important_findings']}
    assert REQUIRED_REVIEW_FINDINGS <= set(findings)
    assert all(findings[item]['status']=='fixed' and findings[item].get('verification') for item in REQUIRED_REVIEW_FINDINGS)
    assert all(item['status'] in {'fixed','verified','deferred'} for item in review['minor_findings'])
    assert review['re_reviewed_after_fixes'] is True
    reviewed=review.get('reviewed_range',{})
    assert reviewed.get('head')==current_head,'reviewed HEAD differs from current HEAD'
    assert reviewed.get('reviewable_tree_sha256')==current_snapshot,'review snapshot differs from current reviewable tree'
    assert reviewed.get('snapshot'),'review snapshot identity is absent'
    return review

def review_resolution(review):
    return {
        'reviewed_snapshot':review['reviewed_range']['snapshot'],
        'reviewed_head':review['reviewed_range']['head'],
        'reviewable_tree_sha256':review['reviewed_range']['reviewable_tree_sha256'],
        'important_findings':review['important_findings'],
        'minor_findings':review['minor_findings'],
        're_reviewed_after_fixes':review['re_reviewed_after_fixes'],
    }

def validate_release_checklist(text,expected_status='pending'):
    assert expected_status in {'pending','passed'}
    for label in ('Hygiene / release gate','Independent whole-branch review'):
        rows=[line for line in text.splitlines() if line.startswith(f'| {label} |')]
        assert len(rows)==1
        expected='PASS' if expected_status=='passed' else 'Pending'
        assert rows[0].split('|')[2].strip().startswith(expected)

def update_release_checklist(text,status,snapshot=None):
    assert status in {'pending','passed'}
    if status=='passed':
        assert isinstance(snapshot,str) and len(snapshot)==64 and all(c in '0123456789abcdef' for c in snapshot)
    lines=text.splitlines()
    row_specs={
        'Hygiene / release gate':(
            f' PASS — reviewable tree SHA-256 `{snapshot}` ' if status=='passed'
            else ' Pending — final verification required '
        ),
        'Independent whole-branch review':(
            f' PASS — post-fix review bound to tree SHA-256 `{snapshot}` ' if status=='passed'
            else ' Pending — fresh post-fix review required '
        ),
    }
    for label,result in row_specs.items():
        indexes=[i for i,line in enumerate(lines) if line.startswith(f'| {label} |')]
        assert len(indexes)==1
        cells=lines[indexes[0]].split('|')
        cells[2]=result
        lines[indexes[0]]='|'.join(cells)
    status_line=next((i for i,line in enumerate(lines) if line.startswith('Local release candidate')),None)
    assert status_line is not None
    line=lines[status_line]
    start=line.find('Local release candidate')
    branch_end=line.find(';',start)
    end=line.find('Chưa merge',branch_end)
    assert start>=0 and branch_end>=0 and end>=0,'release status sentence is absent'
    if status=='passed':
        phrase=f' fresh fixture acceptance, hygiene và publication scans đã đạt; independent post-fix review và release verifier PASS for tree SHA-256 `{snapshot}`; local commit còn pending. '
    else:
        phrase=' fresh fixture acceptance, hygiene và publication scans đã đạt; independent post-fix review và release verifier còn pending; local commit còn pending. '
    lines[status_line]=line[:branch_end+1]+phrase+line[end:]
    return '\n'.join(lines)+'\n'

def run_json_script(script):
    output=subprocess.check_output(['python3',script],cwd=ROOT,text=True)
    return json.loads(output)

def write_release_pending(head):
    checklist=ROOT/'docs/release-checklist.md'
    checklist.write_text(update_release_checklist(checklist.read_text(),'pending'),encoding='utf-8')
    pending={'status':'pending','logic_commit':head,'reason':'release verification has not completed'}
    (ROOT/'docs/evidence/release-summary.json').write_text(json.dumps(pending,ensure_ascii=False,indent=2)+'\n')

def main():
    starting_head=subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip()
    write_release_pending(starting_head)
    a=load('docs/evidence/accepted-run.json');assert a['status']=='passed'
    validate_release_checklist((ROOT/'docs/release-checklist.md').read_text())
    # Recheck live small report values and bindings before hashing the reviewable tree.
    checked=collect(ROOT,a['accepted_run_id'],a['repeat_run_id'])
    assert checked==a,'accepted evidence changed; rebuild documents against selected evidence'
    f=load('docs/evidence/fixture/test-summary.json')
    fixture_totals=validate_fixture_evidence(f,(ROOT/'docs/evidence/fixture/partial-seed-final.log').read_text())
    hygiene=run_json_script('scripts/check_hygiene.py')
    publication=run_json_script('scripts/check_publication.py')
    assert hygiene['status']=='passed', 'fresh repository hygiene check failed'
    assert publication['status']=='passed', 'fresh publication/history scan failed'
    review_record=load('docs/evidence/review-status.json')
    current_head,current_snapshot=reviewable_tree_snapshot(ROOT,review_record['reviewed_range']['base'])
    review=validate_review_evidence(review_record,current_head,current_snapshot)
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
    subprocess.run(['git','diff','--check'],cwd=ROOT,check=True)
    subprocess.run(['git','diff','--cached','--check'],cwd=ROOT,check=True)
    suite_results=f['test_results']
    summary={'status':'passed','accepted_run_id':a['accepted_run_id'],'logic_commit':a['code_commit'],'runtime_image_id':a['runtime_image_id'],'suite_passes':fixture_totals['passed'],'suite_skipped':fixture_totals['skipped'],'fixture_suite_breakdown':{'unit':suite_results[0],'integration':suite_results[1],'e2e':suite_results[2]},'partial_seed_separate':'1 passed','report_pages':d['report']['report_pages'],'slides':d['slides']['slide_count'],'report_chapters':10,'figures':d['report']['figures'],'tables':d['report']['tables'],'slide_charts':d['slides']['editable_charts'],'repro_namespace':r['namespace'],'demo_run_id':demo['run_id'],'reviewed_head':current_head,'reviewable_tree_sha256':current_snapshot,'release_gates':{'hygiene':hygiene['status'],'publication':publication['status'],'independent_review':review['status']},'review_resolution':review_resolution(review),'scope':'same Linux host, immutable demo sources; no cross-DB transaction, benchmark or other-host claim; rubric not supplied; no push/publication performed'}
    summary_path=ROOT/'docs/evidence/release-summary.json'
    summary_path.write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
    try:
        checklist=ROOT/'docs/release-checklist.md'
        passed_checklist=update_release_checklist(checklist.read_text(),'passed',current_snapshot)
        validate_release_checklist(passed_checklist,expected_status='passed')
        checklist.write_text(passed_checklist,encoding='utf-8')
    except Exception:
        write_release_pending(current_head)
        raise
    print(json.dumps(summary,ensure_ascii=False,indent=2))
if __name__=='__main__':main()
