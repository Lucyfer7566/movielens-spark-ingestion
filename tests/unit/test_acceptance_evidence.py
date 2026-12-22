import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

from evidence_text import normalize_cli_output


def test_cli_evidence_normalization_strips_padding_but_preserves_internal_blank_lines():
    captured = "Name: datanode \t\n\nInternal section \t\nNum of Blocks: 0\n\n\n"

    assert normalize_cli_output(captured) == (
        "Name: datanode\n\nInternal section\nNum of Blocks: 0\n"
    )
