"""Exercise the real mpox exact run locator and copy guard without Dagster/S3."""
import ast, json, os, pathlib, tempfile, unittest
from types import SimpleNamespace
from unittest.mock import Mock
path=pathlib.Path("workflows/sim/src/sim/assets/mpox_forecasts.py")
nodes=[n for n in ast.parse(path.read_text()).body if isinstance(n,ast.FunctionDef) and n.name in ("_find_exact_mpox_run_path","copy_mpox_latest")]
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
if __name__=="__main__":unittest.main()
