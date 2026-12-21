"""Preserve small, real run evidence and compare logical reports (not file bytes)."""
import argparse
import csv
import json
import math
from pathlib import Path
import shutil
import subprocess

ROOT=Path(__file__).resolve().parents[1]
def rows(run):
    return {int(r['movie_id']):r for p in (ROOT/'outputs'/run/'report/movies').glob('part-*.csv') for r in csv.DictReader(p.open(encoding='utf-8',newline=''))}
parser=argparse.ArgumentParser(); parser.add_argument('--accepted-run-id',default='movielens-final-01'); parser.add_argument('--repeat-run-id',default='movielens-final-02'); args=parser.parse_args()
a,b=rows(args.accepted_run_id),rows(args.repeat_run_id)
assert set(a)==set(b)
for mid in a:
    x,y=a[mid],b[mid]
    assert x['title']==y['title'] and x['rating_count']==y['rating_count']
    assert (x['avg_rating']==y['avg_rating']=='') or math.isclose(float(x['avg_rating']),float(y['avg_rating']),abs_tol=1e-9,rel_tol=0)
for rid in [args.accepted_run_id,args.repeat_run_id]:
    target=ROOT/'docs/evidence'/rid; target.mkdir(parents=True,exist_ok=True)
    for name in ['metrics.json','verification.json','audit.json','state.json']:
        shutil.copyfile(ROOT/'outputs'/rid/name,target/name)
    shutil.copyfile(ROOT/'data/manifests/source.json',target/'source.json')
    shutil.copyfile(ROOT/'docs/evidence/runtime/software-versions.json',target/'software-versions.json')
summary={'accepted_run_id':args.accepted_run_id,'repeat_run_id':args.repeat_run_id,'compared_report_rows':len(a),'comparison':'title/count exact, avg abs_tol=1e-9; NULL preserved','status':'passed','code_commit':subprocess.check_output(['git','log','-1','--format=%H','--','src','Dockerfile','requirements','docker'],cwd=ROOT,text=True).strip(),'runtime_image_id':subprocess.check_output(['docker','image','inspect','bda501/movielens-spark:local','--format','{{.Id}}'],text=True).strip(),'tests':json.loads((ROOT/'docs/evidence/fixture/test-summary.json').read_text())['test_results'],'note':'test totals taken from final fresh-namespace acceptance; opt-in partial-seed tested separately' }
(ROOT/'docs/evidence/accepted-run.json').write_text(json.dumps(summary,indent=2)+'\n')
print(json.dumps(summary,indent=2))
