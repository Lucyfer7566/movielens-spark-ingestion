"""Compatibility entrypoint for the academic Material-light presentation."""
from pathlib import Path
import subprocess
from build_academic_slides import build
if __name__=='__main__':
    build()
    subprocess.run(['python3',str(Path(__file__).with_name('export_office.py')),str(Path(__file__).resolve().parents[2]/'docs/slides/ThuyetTrinh.pptx')],check=True)
