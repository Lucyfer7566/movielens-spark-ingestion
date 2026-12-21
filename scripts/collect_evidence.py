"""Fail-closed accepted-evidence collector; identities come from runs, not mutable Docker tags."""
import argparse
import csv
import hashlib
import json
import math
from pathlib import Path
import re
import shutil
import sys
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"src"))

def read_report_rows(folder):
    files=sorted(Path(folder).glob('part-*.csv'))
    if not files:raise ValueError('report files are absent')
    result={}
    for path in files:
        with path.open(encoding='utf-8',newline='') as f:
            reader=csv.DictReader(f,strict=True)
            if reader.fieldnames!=['movie_id','title','rating_count','avg_rating']:raise ValueError('report schema mismatch')
            for row in reader:
                if None in row or any(v is None for v in row.values()):raise ValueError('report record has missing/extra fields')
                if not re.fullmatch(r'[1-9][0-9]*',row['movie_id']) or not re.fullmatch(r'0|[1-9][0-9]*',row['rating_count']):raise ValueError('report ID/count invalid')
                mid=int(row['movie_id'])
                if mid in result:raise ValueError('report duplicate movie ID')
                if row['avg_rating'] and not math.isfinite(float(row['avg_rating'])):raise ValueError('report avg not finite')
                result[mid]=row
    if not result:raise ValueError('report is empty')
    return result

def validate_bundle(metrics,state,verification,rows):
    if metrics.get('status')!='success' or state.get('status')!='success' or verification.get('status')!='passed':raise ValueError('run is not successfully verified')
    for key in ['run_id','source_manifest_id']:
        if metrics.get(key)!=state.get(key) or metrics.get(key)!=verification.get(key):raise ValueError('run/source identity mismatch')
    if len(rows)!=metrics['movies_rows'] or len(rows)!=metrics['report_rows'] or len(rows)!=verification['checked_movies']:raise ValueError('report row count mismatch')
    total=sum(int(x['rating_count']) for x in rows.values())
    if total!=metrics['ratings_rows'] or total!=metrics['total_rating_count'] or total!=verification['total_ratings']:raise ValueError('report rating count mismatch')
    provenance=metrics.get('runtime',{}).get('provenance',{})
    other=verification.get('runtime_provenance',{})
    for key,pattern in [('image_id',r'sha256:[0-9a-f]{64}'),('code_revision',r'[0-9a-f]{40}'),('package_sha256',r'[0-9a-f]{64}'),('observed_package_sha256',r'[0-9a-f]{64}')]:
        if not re.fullmatch(pattern,str(provenance.get(key,''))) or provenance.get(key)!=other.get(key):raise ValueError('runtime provenance is absent or inconsistent')
    if provenance['observed_package_sha256']!=provenance['package_sha256']:raise ValueError('package differs from recorded build provenance')
    if not all(verification.get('database_versions',{}).get(x) for x in ['mysql','mongodb']):raise ValueError('observed DB versions are absent')
    return provenance

def report_digest(folder):
    return {p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(Path(folder).glob('part-*.csv'))}

def collect(root,first,second):
    from movielens_ingest.config import validate_run_id
    for run in [first,second]:validate_run_id(run)
    bundles=[]
    for run in [first,second]:
        folder=root/'outputs'/run
        data={name:json.loads((folder/(name+'.json')).read_text()) for name in ['metrics','state','verification','audit']}
        rows=read_report_rows(folder/'report/movies')
        provenance=validate_bundle(data['metrics'],data['state'],data['verification'],rows)
        if data['metrics']['run_id']!=run:raise ValueError('requested run identity differs')
        if data['verification'].get('report_sha256')!=report_digest(folder/'report/movies'):raise ValueError('verification does not bind current report bytes')
        bundles.append((folder,data,rows,provenance))
    (_,x,a,p),(_,y,b,q)=bundles
    if x['metrics']['source_manifest_id']!=y['metrics']['source_manifest_id'] or p!=q:raise ValueError('repeat source/runtime provenance differs')
    if a.keys()!=b.keys():raise ValueError('repeat report key sets differ')
    for key in a:
        left,right=a[key],b[key]
        if left['title']!=right['title'] or left['rating_count']!=right['rating_count']:raise ValueError('repeat report differs')
        if left['avg_rating']==right['avg_rating']=='':continue
        if not left['avg_rating'] or not right['avg_rating'] or not math.isclose(float(left['avg_rating']),float(right['avg_rating']),rel_tol=0,abs_tol=1e-9):raise ValueError('repeat average differs')
    source=json.loads((root/'data/manifests/source.json').read_text())
    if source['archive_sha256']!=x['metrics']['source_manifest_id']:raise ValueError('live CSV manifest differs from source identity')
    for folder,data,rows,provenance in bundles:
        target=root/'docs/evidence'/data['metrics']['run_id'];target.mkdir(parents=True,exist_ok=True)
        for name in ['metrics','state','verification','audit']:shutil.copyfile(folder/(name+'.json'),target/(name+'.json'))
        shutil.copyfile(root/'data/manifests/source.json',target/'source.json')
        versions={'image_id':provenance['image_id'],'code_revision':provenance['code_revision'],'package_sha256':provenance['package_sha256'],'runtime':data['metrics']['runtime'],'databases':data['verification']['database_versions'],'origin':'recorded in this run and verification; not copied from an earlier image'}
        (target/'software-versions.json').write_text(json.dumps(versions,indent=2)+'\n')
    result={'accepted_run_id':first,'repeat_run_id':second,'status':'passed','compared_report_rows':len(a),'code_commit':p['code_revision'],'runtime_image_id':p['image_id'],'package_sha256':p['package_sha256'],'comparison':'full report logical values; title/count exact, avg abs_tol=1e-9; report bytes bound by verification','tests':json.loads((root/'docs/evidence/fixture/test-summary.json').read_text())['test_results'],'provenance':'actual pinned runtime identity recorded before execution; historical final-01/02 provenance was contradictory and is superseded, not repaired'}
    (root/'docs/evidence/accepted-run.json').write_text(json.dumps(result,indent=2)+'\n')
    return result

def main():
    p=argparse.ArgumentParser();p.add_argument('--accepted-run-id',required=True);p.add_argument('--repeat-run-id',required=True);a=p.parse_args()
    print(json.dumps(collect(ROOT,a.accepted_run_id,a.repeat_run_id),indent=2))
if __name__=='__main__':main()
