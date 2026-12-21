from copy import deepcopy
import pytest
from sim.assets.shield_brief_archive import archive_key, sha

def fixture():
    p = {"schema_version":1,"region":"san-diego","local_date":"2026-12-21",
         "publication_status":"draft_review_required","delivery_enabled":False,
         "evidence":{},"reporting":{}}
    p["evidence_sha256"]=sha({"evidence":{},"reporting":{}})
    p["draft_sha256"]=sha(p)
    return p

def test_archive_identity_and_integrity():
    p=fixture()
    assert archive_key(p)==archive_key(deepcopy(p))
    assert p["draft_sha256"] in archive_key(p)
    p["evidence"]["invented"]=99
    with pytest.raises(ValueError):
        archive_key(p)

def test_no_delivery():
    p=fixture()
    p["delivery_enabled"]=True
    with pytest.raises(ValueError):
        archive_key(p)
