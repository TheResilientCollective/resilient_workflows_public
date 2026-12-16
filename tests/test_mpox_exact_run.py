"""Exercise the real mpox exact run locator and copy guard without Dagster/S3."""
import ast, csv, datetime as dt, hashlib, json, os, pathlib, tempfile, unittest
from types import SimpleNamespace
from unittest.mock import Mock
path=pathlib.Path("workflows/sim/src/sim/assets/mpox_forecasts.py")
nodes=[n for n in ast.parse(path.read_text()).body if isinstance(n,ast.FunctionDef) and n.name in ("_find_exact_mpox_run_path","_validate_mpox_release","copy_mpox_latest")]
for n in nodes:n.decorator_list=[]
ns=dict(MPOX_API_RUN_PATH="api_run/",MPOX_BUCKET="resilientmpox",MPOX_LATEST_PATH="latest/",tempfile=tempfile,os=os,json=json,
    get_dagster_logger=lambda:Mock())
exec(compile(ast.Module(body=nodes,type_ignores=[]),str(path),"exec"),ns)
def mock_s3(keys):
    return SimpleNamespace(listPath=lambda *a,**kw:[SimpleNamespace(object_name=k) for k in keys],getClient=Mock())
class TestExactRun(unittest.TestCase):
    def test_exact_match_not_latest(self):
        s=mock_s3(["api_run/older_run205/","api_run/newer_run305/"])
        self.assertEqual(ns["_find_exact_mpox_run_path"](s,205),"api_run/older_run205/")
        for rid in (None,5,999):
            with self.assertRaises(RuntimeError):ns["_find_exact_mpox_run_path"](s,rid)
    def test_duplicate_fails(self):
        with self.assertRaises(RuntimeError):
            ns["_find_exact_mpox_run_path"](mock_s3(["api_run/a_run205/","api_run/b_run205/"]),205)
    def test_incomplete_and_shadow_never_copy(self):
        run="api_run/a_run205/"
        for files in ([run+"results.json"],[run+"results.json",run+"mpox_forecasts.csv"]):
            s=mock_s3(files)
            def download(**kw):pathlib.Path(kw["filename"]).write_text(json.dumps({"summary":{"publishable":False}}))
            s.downloadFile=download
            ctx=SimpleNamespace(resources=SimpleNamespace(s3=s,slack=Mock()))
            with self.assertRaises(RuntimeError):ns["copy_mpox_latest"](ctx,run)
            s.getClient.assert_not_called()
    def test_release_metadata_and_dates(self):
        today=dt.date(2026,12,15)
        sha="251f78c8a82d52cf5095e8f3c36e9bdf5a1c0cd3"
        base=dict(publishable=True,model_revision=sha,predictors=["SanDiego","LosAngelesCounty","Washington","Texas","Illinois","Florida","Georgia","NewYorkCity"],jurisdictions=["SanDiego"],forecast_jurisdictions=["SanDiego"],input_sha256="b"*64,as_of="2026-12-15",forecast_origin_date="2026-12-06",forecast_date="2026-12-20",horizon_weeks=2)
        obs=dict(type="observation",jurisdiction="SanDiego",epiweek_start="2026-12-06",cases=5)
        fc=dict(type="forecast",jurisdiction="SanDiego",epiweek_start="2026-12-20",method="VAR_LASSO",predicted=7,forecast_origin="2026-12-06",horizon_weeks=2,model_version=sha)
        fields=list(dict.fromkeys([*obs,*fc]))
        with tempfile.TemporaryDirectory() as tmp:
            path=pathlib.Path(tmp)/"forecast.csv"
            def check(summary,rows):
                with path.open("w",newline="") as h:
                    w=csv.DictWriter(h,fieldnames=fields);w.writeheader();w.writerows(rows)
                summary={"forecast_csv_sha256":hashlib.sha256(path.read_bytes()).hexdigest(),**summary}
                ns["_validate_mpox_release"](summary,path,as_of=today)
            check(base,[obs,fc])
            # Stale shared VAR does not block a valid independent native forecast.
            mixed=base|{"forecast_origin_date":"2026-11-22","forecast_date":"2026-12-06",
              "primary_forecasts":[{"jurisdiction":"SanDiego","method":"AR_LASSO","origin":"2026-12-06","target":"2026-12-20","classification":"future_week"}]}
            check(mixed,[obs,fc|{"method":"AR_LASSO"}])
            current=mixed|{"primary_forecasts":[{"jurisdiction":"SanDiego","method":"AR_LASSO","origin":"2026-11-29","target":"2026-12-13","classification":"current_week"}]}
            check(current,[obs|{"epiweek_start":"2026-11-29"},fc|{"method":"AR_LASSO","forecast_origin":"2026-11-29","epiweek_start":"2026-12-13"}])
            for bad in (mixed|{"primary_forecasts":[]},mixed|{"primary_forecasts":[{"jurisdiction":"SanDiego","method":"VAR_LASSO","origin":"2026-12-06","target":"2026-12-20","classification":"future_week"}]}):
                with self.assertRaises(RuntimeError):check(bad,[obs,fc|{"method":"AR_LASSO"}])
            with self.assertRaises(RuntimeError):check(mixed,[obs,fc])
            for changes in ({"publishable":False},{"publishable":None},{"model_revision":"a"*40},{"predictors":["SanDiego"]},{"predictors":["SanDiego","Philadelphia"]},{"jurisdictions":["Ohio"]},{"forecast_jurisdictions":["Washington"]},{"forecast_csv_sha256":"c"*64},{"input_sha256":""},{"as_of":"2026-12-06"},{"forecast_origin_date":"2026-11-29"},{"forecast_date":"2026-12-13"},{"horizon_weeks":1}):
                with self.subTest(changes=changes), self.assertRaises(RuntimeError):check(base|changes,[obs,fc])
            for rows in ([obs,fc|{"epiweek_start":"2026-12-06"}],[obs,fc|{"predicted":"NaN"}],[obs,fc|{"forecast_origin":"2026-11-29"}],[obs,fc,fc],[obs|{"epiweek_start":"2026-12-20"},fc],[fc],[obs]):
                with self.subTest(rows=rows), self.assertRaises(RuntimeError):check(base,rows)
if __name__=="__main__":unittest.main()
