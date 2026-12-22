"""Evidence gates fail closed on absent/duplicate reports and identity drift."""
import importlib.util
from pathlib import Path
import pytest

PATH=Path(__file__).parents[2]/'scripts/collect_evidence.py'

def collector():
    spec=importlib.util.spec_from_file_location('collector_under_test',PATH)
    module=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

def test_collector_missing_report_never_becomes_empty_pass(tmp_path):
    c=collector()
    with pytest.raises(ValueError,match='report'):
        c.read_report_rows(tmp_path/'absent')

def test_collector_duplicate_movie_id_is_not_overwritten(tmp_path):
    c=collector(); (tmp_path/'part-1.csv').write_text('movie_id,title,rating_count,avg_rating\n1,A,0,\n1,WRONG,0,\n')
    with pytest.raises(ValueError,match='duplicate'):
        c.read_report_rows(tmp_path)

def test_bundle_rejects_stale_verification_and_image_disagreement():
    c=collector()
    base={'run_id':'a','dataset':'fixture','source_manifest_id':'a'*64,'status':'success','movies_rows':1,'report_rows':1,'ratings_rows':0,'total_rating_count':0,'runtime':{'provenance':{'image_id':'sha256:'+'b'*64,'code_revision':'c'*40,'package_sha256':'d'*64,'observed_package_sha256':'d'*64}}}
    verification={'run_id':'WRONG','source_manifest_id':'a'*64,'status':'passed','checked_movies':1,'total_ratings':0,'runtime_provenance':base['runtime']['provenance'],'database_versions':{'mysql':'x','mongodb':'y'}}
    with pytest.raises(ValueError,match='identity'):
        c.validate_bundle(base,{'run_id':'a','status':'success','source_manifest_id':'a'*64},verification,{1:{'movie_id':'1','title':'A','rating_count':'0','avg_rating':''}})
    verification['run_id']='a';verification['runtime_provenance']={**base['runtime']['provenance'],'image_id':'sha256:'+'e'*64}
    with pytest.raises(ValueError,match='provenance'):
        c.validate_bundle(base,{'run_id':'a','status':'success','source_manifest_id':'a'*64},verification,{1:{'movie_id':'1','title':'A','rating_count':'0','avg_rating':''}})

def test_runtime_provenance_comes_from_build_and_immutable_image(monkeypatch,tmp_path):
    from movielens_ingest.provenance import runtime_provenance
    import json
    p=tmp_path/'build-info.json';p.write_text(json.dumps({'code_revision':'a'*40,'package_sha256':'b'*64}))
    monkeypatch.setenv('BDA501_IMAGE_ID','sha256:'+'c'*64)
    monkeypatch.setenv('BDA501_BUILD_INFO',str(p))
    result=runtime_provenance()
    assert result['image_id']=='sha256:'+'c'*64
    assert result['code_revision']=='a'*40
    assert result['package_sha256']=='b'*64


def test_runtime_provenance_records_spark_hadoop_and_hdfs_image(monkeypatch, tmp_path):
    from movielens_ingest.provenance import runtime_provenance
    import json

    p = tmp_path / 'build-info.json'
    p.write_text(json.dumps({'code_revision': 'a' * 40, 'package_sha256': 'b' * 64}))
    monkeypatch.setenv('BDA501_IMAGE_ID', 'sha256:' + 'c' * 64)
    monkeypatch.setenv('BDA501_BUILD_INFO', str(p))
    monkeypatch.setenv(
        'HDFS_IMAGE_REF',
        'ghcr.io/apache/hadoop:3.4.3@sha256:2913159244f766a2e4acf370c3cef7a5c0292989b0085e66bc870ba27d576b57',
    )

    result = runtime_provenance()

    assert result['spark_version'] == '3.5.10'
    assert result['hadoop_client_version'] == '3.3.4'
    assert result['hdfs_server_image_ref'] == (
        'ghcr.io/apache/hadoop:3.4.3@sha256:2913159244f766a2e4acf370c3cef7a5c0292989b0085e66bc870ba27d576b57'
    )
