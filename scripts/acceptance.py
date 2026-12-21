"""Run on the Docker host; every run creates a new disposable namespace."""
import json
import os
from pathlib import Path
import re
import subprocess
import time

ROOT=Path(__file__).resolve().parents[1]
os.chdir(ROOT)
project=f"bda501-test-{time.time_ns()}"
evidence=ROOT/"docs/evidence/fixture"
evidence.mkdir(parents=True,exist_ok=True)
log=[]
secrets=[line.split('=',1)[1] for line in (ROOT/'.env').read_text().splitlines() if 'PASSWORD=' in line]
def run(args, expected=0):
    r=subprocess.run(args,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
    text=r.stdout
    if any(s and s in text for s in secrets):
        raise RuntimeError('secret detected in command output (values suppressed)')
    log.append('$ '+' '.join(args)+'\n'+text)
    print(text[-2500:],flush=True)
    if r.returncode!=expected: raise RuntimeError(f'command exit {r.returncode}, expected {expected}')
    return text
base=['./project.sh','--project',project]
compose=['docker','compose','--project-name',project]
try:
    run(base+['build'])
    run(base+['up'])
    run(base+['seed','--dataset','fixture'])
    tests=run(base+['test','--suite','all'])
    run(base+['run','--dataset','fixture','--run-id',project+'-good'])
    good=ROOT/'outputs'/(project+'-good')
    saved=(good/'metrics.json').read_bytes()
    run(base+['verify','--run-id',project+'-good'])
    negatives=[]
    for db in ['mysql','mongo']:
        try:
            run(compose+['stop',db])
            rid=project+'-down-'+db
            run(base+['run','--dataset','fixture','--run-id',rid],expected=2)
            assert not (ROOT/'outputs'/rid/'metrics.json').exists()
            assert json.loads((ROOT/'outputs'/rid/'state.json').read_text())['status']=='failed'
            assert (good/'metrics.json').read_bytes()==saved
            negatives.append({'case':db+' stopped','exit_code':2,'status':'passed'})
        finally: run(base+['up'])
    summary={'project':project,'fixture_run_id':project+'-good','test_results':[{'passed':int(p),'skipped':int(s or 0)} for p,s in re.findall(r'(\d+) passed(?:, (\d+) skipped)?',tests)],'database_down_tests':negatives,'secret_scan':'passed','namespace_volumes':'retained; containers stopped, no other volumes touched'}
    (evidence/'test-summary.json').write_text(json.dumps(summary,indent=2)+'\n')
    for name in ['metrics.json','verification.json','audit.json']:
        (evidence/name).write_bytes((good/name).read_bytes())
finally:
    run(base+['down'])
    (evidence/'acceptance.log').write_text('\n'.join(line.rstrip() for line in '\n'.join(log).splitlines())+'\n')
