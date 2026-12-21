import csv
import pytest
from movielens_ingest.verifier import VerificationError, verify_report

def test_independent_verifier_detects_wrong_values_with_unchanged_counts(tmp_path):
    m=tmp_path/"movies.csv"; r=tmp_path/"ratings.csv"; report=tmp_path/"report.csv"
    m.write_text("movieId,title\n1,A\n2,B\n", encoding="utf-8")
    r.write_text("userId,movieId,rating\n10,1,4.0\n11,1,5.0\n", encoding="utf-8")
    good="movie_id,title,rating_count,avg_rating\n1,A,2,4.5\n2,B,0,\n"
    report.write_text(good)
    assert verify_report(m,r,[report])["checked_movies"] == 2
    for bad in [good.replace("2,4.5","2,4.0"),good.replace("1,A","1,WRONG"),good.replace("2,B,0,","2,B,0,0")]:
        report.write_text(bad)
        with pytest.raises(VerificationError): verify_report(m,r,[report])
