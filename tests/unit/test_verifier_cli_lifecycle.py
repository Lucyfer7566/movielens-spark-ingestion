"""CLI preflight failure must invalidate an older verification pass too."""
import json
from pathlib import Path
import pytest
from movielens_ingest import seed,verifier

def test_cli_checksum_failure_replaces_stale_verification_with_failed(tmp_path,monkeypatch,capsys):
    run=tmp_path/'outputs'/'case';run.mkdir(parents=True)
    (run/'state.json').write_text(json.dumps({'dataset':'fixture','source_manifest_id':'a'*64}))
    (run/'verification.json').write_text(json.dumps({'status':'passed'}))
    def bad_paths(*args):raise seed.SeedError('DO_NOT_EXPOSE_CONNECTOR_OR_SECRET_TEXT')
    monkeypatch.setattr(seed,'_paths_for_dataset',bad_paths)
    assert verifier.main(['--run-id','case','--project-root',str(tmp_path)])==2
    assert json.loads((run/'verification.json').read_text())['status']=='failed'
    assert 'DO_NOT_EXPOSE' not in capsys.readouterr().err
