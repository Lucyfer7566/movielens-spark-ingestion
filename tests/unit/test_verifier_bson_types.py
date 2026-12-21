"""MongoDB BSON int64 is permitted by the source contract; bool/double IDs are not."""
from bson.int64 import Int64
import pytest
from movielens_ingest.verifier import VerificationError,_validate_raw_rows

def test_verifier_accepts_valid_bson_int64_ids():
    _validate_raw_rows([(Int64(1),Int64(2),4.5)],'ratings')

@pytest.mark.parametrize('bad',[True,False,1.0,1.5])
def test_verifier_still_rejects_boolean_and_double_ids(bad):
    with pytest.raises(VerificationError):
        _validate_raw_rows([(bad,2,4.5)],'ratings')
