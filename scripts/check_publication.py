"""Conservative pre-publication scan of HEAD history and tracked working files; never print secrets."""
from pathlib import Path
import io
import json
import re
import subprocess
import zipfile
ROOT=Path(__file__).resolve().parents[1]
def git(*args,input=None):return subprocess.check_output(['git',*args],cwd=ROOT,input=input)
def main():
    secrets=[line.split('=',1)[1].encode() for line in (ROOT/'.env').read_text().splitlines() if 'PASSWORD=' in line and line.split('=',1)[1]]
    patterns=[('private_key',rb'-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----'),('github_token',rb'\b(?:gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{40,})\b'),('aws_access_key',rb'\b(?:AKIA|ASIA)[A-Z0-9]{16}\b'),('api_key',rb'\bsk-(?:proj-)?[A-Za-z0-9_-]{40,}\b'),('embedded_db_credentials',rb'(?:mongodb(?:\+srv)?|mysql)://[A-Za-z0-9._%+-]+:[A-Za-z0-9._%+-]{8,}@')]
    rules=[(name,re.compile(pattern)) for name,pattern in patterns]
    issues=[];names=set();office_count=0
    def inspect(raw,path,identity):
        nonlocal office_count
        blobs=[raw]
        if path.endswith(('.docx','.pptx')):
            office_count+=1
            try:
                with zipfile.ZipFile(io.BytesIO(raw)) as z:
                    for info in z.infolist():
                        if info.file_size>20_000_000:raise ValueError('oversized Office member')
                        blobs.append(z.read(info))
            except (ValueError,zipfile.BadZipFile):issues.append({'file':path,'object':identity,'issue':'Office package inspection failed'})
        for blob in blobs:
            if any(value in blob for value in secrets):issues.append({'file':path,'object':identity,'issue':'exact local secret; value suppressed'})
            for name,pattern in rules:
                if pattern.search(blob):issues.append({'file':path,'object':identity,'issue':name+' pattern; value suppressed'})
    # All historical paths matter, including a forbidden file deleted before HEAD.
    historical_paths={part.lstrip('\n') for part in git('log','--format=','--name-only','-z','HEAD').decode().split('\0') if part.strip()}
    for path in historical_paths:
        parts=Path(path).parts
        forbidden=(any(p=='.env' or p.startswith('.env.') and p!='.env.example' for p in parts) or path.startswith(('data/raw/','outputs/','.superpowers/','.venv/','venv/','.mysql-data/','.mongo-data/')) and not path.endswith('.gitkeep'))
        if forbidden:issues.append({'file':path,'issue':'forbidden path in publishable history'})
    objects={line.split(' ',1)[0]:line.split(' ',1)[1] if ' ' in line else '' for line in git('rev-list','--objects','HEAD').decode().splitlines()}
    checks=git('cat-file','--batch-check',input=('\n'.join(objects)+'\n').encode()).decode().splitlines()
    blobs=[line.split()[0] for line in checks if line.split()[1]=='blob']
    batch=git('cat-file','--batch',input=('\n'.join(blobs)+'\n').encode());offset=0;total_bytes=0;max_bytes=0
    for oid in blobs:
        end=batch.index(b'\n',offset);header=batch[offset:end].split();size=int(header[2]);offset=end+1
        raw=batch[offset:offset+size];offset+=size+1;total_bytes+=size;max_bytes=max(max_bytes,size)
        inspect(raw,objects[oid],oid)
    tracked=[p for p in git('ls-files','-z').decode().split('\0') if p]
    for path in tracked:
        if (ROOT/path).is_file():inspect((ROOT/path).read_bytes(),path,'working-tree')
    result={'status':'passed' if not issues else 'failed','history_tip':git('rev-parse','HEAD').decode().strip(),'commits_checked':int(git('rev-list','--count','HEAD')),'unique_history_blobs_checked':len(blobs),'tracked_working_files_checked':len(tracked),'history_blob_bytes':total_bytes,'largest_history_blob_bytes':max_bytes,'office_packages_checked_in_history_and_worktree':office_count,'issues':issues,'scope':'all HEAD-reachable historical blobs and tracked working files; exact current local passwords plus selected common secret formats, Office members expanded; not a universal secret detector','publication_policy':'retain source/tests/rebuildable documents and small evidence for provenance; never publish raw dataset ZIP/CSV, large outputs, secrets, DB volumes or local caches'}
    print(json.dumps(result,ensure_ascii=False,indent=2));return int(bool(issues))
if __name__=='__main__':raise SystemExit(main())
