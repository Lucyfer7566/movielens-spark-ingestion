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


def test_verifier_storage_construction_failure_stops_owned_spark(monkeypatch):
    class FakeSpark:
        stopped = False

        def stop(self):
            self.stopped = True

    spark = FakeSpark()
    monkeypatch.setattr(verifier, "_open_verifier_spark", lambda: (spark, True))
    with pytest.raises(OSError, match="construct failed"):
        verifier._open_verifier_runtime(
            storage_factory=lambda _: (_ for _ in ()).throw(OSError("construct failed"))
        )

    assert spark.stopped


def test_spark_startup_failure_stops_new_active_context(monkeypatch):
    from pyspark import SparkContext
    from movielens_ingest import pipeline

    class FakeContext:
        stopped = False

        def stop(self):
            self.stopped = True

    context = FakeContext()
    monkeypatch.setattr(SparkContext, "_active_spark_context", None)

    def fail_after_context_creation():
        SparkContext._active_spark_context = context
        raise OSError("Spark startup failed")

    monkeypatch.setattr(pipeline, "_new_spark_session", fail_after_context_creation)
    with pytest.raises(OSError, match="Spark startup failed"):
        verifier._open_verifier_spark()
    assert context.stopped
