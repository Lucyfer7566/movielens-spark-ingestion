"""Observe host hardware; not a peak-resource measurement during an old run."""
from pathlib import Path
import json,os,platform,subprocess
from datetime import datetime,timezone
ROOT=Path(__file__).resolve().parents[2]
result={"observed_at_utc":datetime.now(timezone.utc).isoformat(),"cpu_logical":os.cpu_count(),"cpu_model":next(x.split(":",1)[1].strip() for x in open("/proc/cpuinfo") if x.startswith("model name")),"mem_total_kib":int(next(x.split()[1] for x in open("/proc/meminfo") if x.startswith("MemTotal"))),"kernel":platform.release(),"architecture":platform.machine(),"docker":subprocess.check_output(["docker","--version"],text=True).strip(),"compose":subprocess.check_output(["docker","compose","version","--short"],text=True).strip(),"interpretation":"current hardware observation on original Linux host; no recorded CPU/RAM peak of accepted runs"}
p=ROOT/'docs/evidence/academic-revision';p.mkdir(parents=True,exist_ok=True)
(p/'host.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result,indent=2))
