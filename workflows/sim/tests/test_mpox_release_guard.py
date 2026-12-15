import importlib.util
import csv
import io
import json
import unittest
from pathlib import Path
path=Path(__file__).resolve().parents[1]/"src/sim/assets/mpox_release_guard.py"
spec=importlib.util.spec_from_file_location("guard",path)
g=importlib.util.module_from_spec(spec);spec.loader.exec_module(g)
class Test(unittest.TestCase):
    def setUp(self):
        self.meta=dict(model_revision=g.REFERENCE,input_sha256="a"*64,source_release_id="certified-test",publishable=True,status="validated_reference",predictors=list(g.PREDICTORS),methods=list(g.METHODS),**{"lambda":.1},var_lags=25,ar_lags=8,horizon_weeks=2,as_of="2026-11-30",forecast_origin_date="2026-11-29",forecast_date="2026-12-13")
        self.rows=[dict(epiweek_start="2026-11-29",jurisdiction="SanDiego",cases=8,type="observation")]
        self.rows += [dict(epiweek_start="2026-12-13",jurisdiction="SanDiego",type="forecast",method=m,predicted=8,forecast_origin="2026-11-29",model_version=g.REFERENCE,horizon_weeks=2) for m in g.METHODS]
    def check(self, staging=False):
        buf=io.StringIO(); w=csv.DictWriter(buf,fieldnames=["epiweek_start","jurisdiction","cases","type","method","predicted","forecast_origin","model_version","horizon_weeks","lower_ci","upper_ci"]);w.writeheader();w.writerows(self.rows)
        return g.validate_release(buf.getvalue().encode(),json.dumps(dict(summary=self.meta)).encode(),input_sha="a"*64,issue_date="2026-11-30",source_release_id="certified-test",staging=staging)
    def test_valid(self): self.assertEqual(self.check()["forecast_date"],"2026-12-13")
    def test_staging(self):
        self.meta.update(publishable=False,status="staging_unvalidated")
        self.check(staging=True)
        with self.assertRaises(ValueError):self.check()
    def test_exact(self):
        self.assertEqual(g.exact_run_path("api_run/2026_run12/",12),"api_run/2026_run12/")
        for path in [None,"api_run/2026_run112","api_run/2026_run13"]:
            with self.assertRaises(ValueError):g.exact_run_path(path,12)
    def test_naive_zero(self):
        next(r for r in self.rows if r.get("method")=="NAIVE")["predicted"]=0
        with self.assertRaises(ValueError):self.check()
    def test_wrong_input(self):
        self.meta["input_sha256"]="b"*64
        with self.assertRaises(ValueError):self.check()
    def test_missing_cohort(self):
        self.meta["predictors"].remove("Philadelphia")
        with self.assertRaises(ValueError):self.check()
    def test_unapproved(self):
        self.meta["publishable"]=False
        with self.assertRaises(ValueError):self.check()
    def test_target_overlap(self):
        self.rows.append(dict(epiweek_start="2026-12-13",jurisdiction="SanDiego",cases=8,type="observation"))
        with self.assertRaises(ValueError):self.check()
    def test_missing_model(self):
        self.rows.pop()
        with self.assertRaises(ValueError):self.check()
    def test_valid_model_zero(self):
        next(r for r in self.rows if r.get("method")=="VAR_LASSO")["predicted"]=0
        self.check()
if __name__=="__main__":unittest.main()
