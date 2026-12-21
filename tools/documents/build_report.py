"""Compatibility entrypoint for the evidence-driven ten-chapter academic report."""
from pathlib import Path
import subprocess
from build_academic_report import build
if __name__=='__main__':
    build()
    root=Path(__file__).resolve().parents[2]
    subprocess.run(['python3',str(root/'tools/documents/export_office.py'),str(root/'docs/report/BaoCao.docx')],check=True)
