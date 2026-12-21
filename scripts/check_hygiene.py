"""Scan tracked content (including Office ZIP members) for actual local secrets."""
from pathlib import Path
import io
import json
import subprocess
import zipfile
ROOT=Path(__file__).resolve().parents[1]
tracked=subprocess.check_output(['git','ls-files','-z'],cwd=ROOT).decode().split('\0')
secrets=[line.split('=',1)[1].encode() for line in (ROOT/'.env').read_text().splitlines() if 'PASSWORD=' in line]
issues=[];sizes={}
for name in filter(None,tracked):
    path=ROOT/name
    if not path.is_file():continue
    if name=='.env' or name.startswith(('data/raw/','outputs/','.venv/')) and not name.endswith('.gitkeep'):
        issues.append({'file':name,'issue':'forbidden generated/secret path'})
    raw=path.read_bytes()
    blobs=[raw]
    if path.suffix in ('.docx','.pptx'):
        with zipfile.ZipFile(io.BytesIO(raw)) as z:
            blobs.extend(z.read(n) for n in z.namelist())
    if any(s and s in b for s in secrets for b in blobs):issues.append({'file':name,'issue':'actual .env secret detected; value suppressed'})
    if path.suffix in ('.pdf','.docx','.pptx'):sizes[name]=len(raw)
result={'status':'passed' if not issues else 'failed','tracked_files_checked':len(list(filter(None,tracked))),'issues':issues,'artifact_bytes':sizes,'scope':'exact local .env password values and forbidden paths; not a universal secret detector'}
(ROOT/'docs/evidence/git-hygiene.json').write_text(json.dumps(result,indent=2)+'\n')
print(json.dumps(result,indent=2))
raise SystemExit(bool(issues))
