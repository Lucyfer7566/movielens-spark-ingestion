import json
from dataclasses import replace
from uuid import uuid4
import pytest
from pymongo import MongoClient
from movielens_ingest.config import RunConfig
from movielens_ingest.pipeline import run_pipeline, PipelineError, RunAlreadyExistsError

@pytest.fixture(scope="module")
def accepted(tmp_path_factory):
    root=tmp_path_factory.mktemp("e2e")
    config=RunConfig.from_env("fixture",f"accepted-{uuid4().hex}",root)
    result=run_pipeline(config)
    assert result["status"]=="success"
    audit=json.loads((config.run_dir/"audit.json").read_text())
    assert [(r["movie_id"],r["rating_count"],r["avg_rating"]) for r in audit["sample_movies"]]==[(1,2,4.5),(2,1,2.5),(3,0,None)]
    return config, (config.run_dir/"metrics.json").read_bytes()

@pytest.mark.parametrize("field",["mysql_password","mongo_password"])
def test_bad_credentials_fail_without_success_metrics_or_secret_leak(accepted, field):
    original,saved=accepted
    config=replace(original,run_id=f"wrong-{field}-{uuid4().hex}",**{field:"DO_NOT_LOG_THIS_PASSWORD"})
    with pytest.raises(PipelineError): run_pipeline(config)
    assert not (config.run_dir/"metrics.json").exists()
    assert "DO_NOT_LOG_THIS_PASSWORD" not in (config.run_dir/"failure.json").read_text()
    assert (original.run_dir/"metrics.json").read_bytes()==saved

def test_duplicate_id_rejected_without_touching_success(accepted):
    config,saved=accepted
    with pytest.raises(RunAlreadyExistsError): run_pipeline(config)
    assert (config.run_dir/"metrics.json").read_bytes()==saved

def test_pending_source_rejected_and_marker_restored(accepted):
    import os
    original,saved=accepted
    client=MongoClient(host=os.environ["MONGO_HOST"],username=os.environ["MONGO_SEED_USER"],password=os.environ["MONGO_SEED_PASSWORD"],authSource=os.environ["MONGO_DATABASE"])
    markers=client[os.environ["MONGO_DATABASE"]].seed_metadata
    config=replace(original,run_id=f"pending-{uuid4().hex}")
    try:
        markers.update_one({"_id":"active"},{"$set":{"status":"pending"}})
        with pytest.raises(PipelineError): run_pipeline(config)
        assert not (config.run_dir/"metrics.json").exists()
    finally:
        markers.update_one({"_id":"active"},{"$set":{"status":"ready"}})
        assert markers.find_one({"_id":"active"})["status"]=="ready"
        client.close()
    assert (original.run_dir/"metrics.json").read_bytes()==saved
