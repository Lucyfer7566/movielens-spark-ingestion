"""Host Python + LibreOffice UNO: refresh TOCs/fields, store Office and export same document."""
from pathlib import Path
import argparse
import socket
import subprocess
import time
import uno
from com.sun.star.beans import PropertyValue
ROOT=Path(__file__).resolve().parents[2]
def prop(name,value):
    p=PropertyValue();p.Name=name;p.Value=value;return p
parser=argparse.ArgumentParser();parser.add_argument('files',nargs='+',type=Path);args=parser.parse_args()
with socket.socket() as s:s.bind(('127.0.0.1',0));port=s.getsockname()[1]
profile=ROOT/'.superpowers/lo-academic';profile.mkdir(parents=True,exist_ok=True)
process=subprocess.Popen(['libreoffice','-env:UserInstallation='+profile.as_uri(),'--headless',f'--accept=socket,host=127.0.0.1,port={port};urp;StarOffice.ComponentContext','--norestore','--nodefault','--nofirststartwizard'],stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
try:
    local=uno.getComponentContext();resolver=local.ServiceManager.createInstanceWithContext('com.sun.star.bridge.UnoUrlResolver',local)
    remote=None
    for _ in range(100):
        try:remote=resolver.resolve(f'uno:socket,host=127.0.0.1,port={port};urp;StarOffice.ComponentContext');break
        except Exception:time.sleep(.15)
    if remote is None:raise RuntimeError('LibreOffice UNO connection unavailable')
    desktop=remote.ServiceManager.createInstanceWithContext('com.sun.star.frame.Desktop',remote)
    for path in args.files:
        path=path.resolve();doc=desktop.loadComponentFromURL(path.as_uri(),'_blank',0,(prop('Hidden',True),prop('ReadOnly',False),prop('UpdateDocMode',3)))
        if doc is None:raise RuntimeError('LibreOffice did not load '+str(path))
        try:
            if path.suffix.lower()=='.docx':
                # Reflow repeatedly: TOCs and figure/table indices can change pagination.
                for _ in range(3):
                    indexes=doc.getDocumentIndexes()
                    for i in range(indexes.getCount()):indexes.getByIndex(i).update()
                    doc.getTextFields().refresh()
                doc.store()
                pdf_filter='writer_pdf_Export'
            else:pdf_filter='impress_pdf_Export'
            dest=path.with_suffix('.pdf');doc.storeToURL(dest.as_uri(),(prop('FilterName',pdf_filter),prop('Overwrite',True)))
            if not dest.exists() or dest.stat().st_size==0:raise RuntimeError('No exported PDF')
            print(str(dest))
        finally:doc.close(True)
    desktop.terminate()
finally:
    try:process.wait(timeout=15)
    except subprocess.TimeoutExpired:process.terminate();process.wait(timeout=10)
