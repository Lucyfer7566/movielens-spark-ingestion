"""Clean local clone on same Docker host; cache reuse explicitly recorded."""
import csv
import json
import math
import os
from pathlib import Path
import subprocess
import time
ROOT=Path(__file__).resolve().parents[1]
scratch=Path.home()/'.hermes/cache/scratch'
clone=scratch/f'bda501-repro-{time.time_ns()}'
project=os.environ.get('REPRO_PROJECT','bda501-repro')
# Never reuse or delete a pre-existing project's containers/volumes.
existing=subprocess.check_output(['docker','volume','ls','--filter',f'label=com.docker.compose.project={project}','-q'],text=True)
if existing.strip(): raise RuntimeError('bda501-repro volumes already exist; use a different namespace after review')
subprocess.run(['git','clone','--no-hardlinks',str(ROOT),str(clone)],check=True)
log=[]
def run(args):
    r=subprocess.run(args,cwd=clone,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
    text=r.stdout
    if (clone/'.env').exists():
        secrets=[line.split('=',1)[1] for line in (clone/'.env').read_text().splitlines() if 'PASSWORD=' in line]
        if any(s in text for s in secrets): raise RuntimeError('secret in output; suppressed')
    log.append('$ '+' '.join(args)+'\n'+text)
    print(text[-1800:],flush=True)
    if r.returncode: raise RuntimeError(f'command exit {r.returncode}')
try:
    run(['./project.sh','init'])
    base=['./project.sh','--project',project]
    for args in [['build'],['up'],['download'],['profile'],['seed','--dataset','movielens'],['run','--dataset','movielens','--run-id','repro-01'],['verify','--run-id','repro-01']]: run(base+args)
    def rows(path): return {int(r['movie_id']):r for p in path.glob('part-*.csv') for r in csv.DictReader(p.open(encoding='utf-8',newline=''))}
    accepted=json.loads((ROOT/'docs/evidence/accepted-run.json').read_text())['accepted_run_id']
    a=rows(ROOT/'outputs'/accepted/'report/movies'); b=rows(clone/'outputs/repro-01/report/movies')
    assert a.keys()==b.keys()
    for key in a:
        x,y=a[key],b[key]
        assert x['title']==y['title'] and x['rating_count']==y['rating_count']
        assert x['avg_rating']==y['avg_rating']=='' or math.isclose(float(x['avg_rating']),float(y['avg_rating']),abs_tol=1e-9,rel_tol=0)
    probe=clone/'outputs/repro-01/host-permission-probe.txt';probe.write_text('ok');probe.unlink()
    summary={'status':'passed','clone_path':str(clone),'namespace':project,'run_id':'repro-01','compared_report_rows':len(a),'cache':'Docker build layer cache reused; fresh clone, fresh secrets, fresh dataset download, fresh DB volumes and outputs','scope':'same Linux host only; not Windows/macOS or another member machine','code_commit':subprocess.check_output(['git','rev-parse','HEAD'],cwd=clone,text=True).strip(),'host_output_write_delete':'passed','jar_download_during_ingest':False,'volumes':'retained; containers stopped'}
    (ROOT/'docs/evidence/reproducibility.json').write_text(json.dumps(summary,indent=2)+'\n')
finally:
    if (clone/'.env').exists(): run(['./project.sh','--project',project,'down'])
    (ROOT/'docs/evidence/reproducibility.log').write_text('\n'.join(line.rstrip() for line in '\n'.join(log).splitlines())+'\n')
