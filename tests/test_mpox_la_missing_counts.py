"""Run the actual LA asset body with mock HTTP and S3; no production writes."""
import ast, datetime as dt, pathlib, unittest
from types import SimpleNamespace
from unittest.mock import Mock
import pandas as pd
from epiweeks import Week
import json

PATH=pathlib.Path("workflows/pathogens/src/pathogens/assets/mpox_others.py")
def run_asset(rows,status_error=None,payload=None):
    raw_frames=[]
    basic_frames=[]
    stat_counts=[]
    store=SimpleNamespace(objectMetadata=lambda **kw:kw,text_to_s3=Mock(),
        dataframe_to_s3=lambda df,*a,**kw:raw_frames.append(df.copy()),
        store_dataframe_to_s3=lambda df,*a,**kw:basic_frames.append(df.copy()))
    response=Mock()
    response.raise_for_status.side_effect=status_error
    response.json.return_value={"results":[{"result":{"data":{"dsr":{"DS":[{"PH":[{},{"DM1":rows}]}]}}}}]} if payload is None else payload
    requests=SimpleNamespace(post=Mock(return_value=response))
    def stat(**kw):
        stat_counts.append(kw["count"])
        return pd.DataFrame([kw])
    logger=Mock()
    ns=dict(requests=requests,json=json,pd=pd,datetime=dt.datetime,Week=Week,
        store_assets=store,s3_output_path="test/",s3_latest_path="test",
        get_dagster_logger=lambda:logger,
        ResilientEpiProcessor=lambda:SimpleNamespace(process_basic_epidemiology_data=lambda df,**kw:df.copy()),
        create_statistical_extension_record=stat,EpidemiologyValidationError=ValueError)
    fn=next(n for n in ast.parse(PATH.read_text()).body if isinstance(n,ast.FunctionDef) and n.name=="mpox_la_powerbi")
    fn.decorator_list=[]
    exec(compile(ast.Module(body=[fn],type_ignores=[]),str(PATH),"exec"),ns)
    ns["mpox_la_powerbi"](SimpleNamespace(resources=SimpleNamespace(s3=object())))
    logger.error.assert_not_called()
    response.raise_for_status.assert_called_once()
    assert requests.post.call_args.kwargs["timeout"]==60
    return raw_frames,basic_frames,stat_counts

class TestLA(unittest.TestCase):
    def test_actual_zero_retained_missing_excluded(self):
        ts=lambda d:int(dt.datetime(2026,11,d,tzinfo=dt.timezone.utc).timestamp()*1000)
        raw,basic,stats=run_asset([{"C":[ts(1),4]},{"C":[ts(8),0]},{"C":[ts(15)]},{"C":[ts(22),None]}])
        self.assertEqual(raw[0]["isfill"].tolist(),["false","false","true","true"])
        self.assertEqual(raw[0]["cases"].isna().tolist(),[False,False,True,True])
        self.assertEqual(basic[0]["Count"].tolist(),[4,0])
        self.assertEqual(stats,[4,0])
    def test_powerbi_repeat_is_not_missing(self):
        ts=lambda d:int(dt.datetime(2026,11,d,tzinfo=dt.timezone.utc).timestamp()*1000)
        schema=[{"N":n} for n in ["G0","M0","M1","M2","M3","M4","M5","M6","M7","M8","M9"]]
        raw,basic,stats=run_asset([
            {"S":schema,"C":[ts(1),4,"#,0","'N/A'","black","gray"],"Ø":1368},
            {"C":[ts(8)],"R":2046},
            {"C":[ts(15),0],"R":2044},
            {"C":[ts(22)],"R":2046},
            {"C":[ts(29)],"R":2044,"Ø":2},
        ])
        self.assertEqual(raw[0]["isfill"].tolist(),["false","false","false","false","true"])
        self.assertEqual(basic[0]["Count"].tolist(),[4,4,0,0])
        self.assertEqual(stats,[4,4,0,0])
    def test_invalid_compression_fails_closed(self):
        ts=int(dt.datetime(2026,11,1,tzinfo=dt.timezone.utc).timestamp()*1000)
        with self.assertRaises(ValueError):run_asset([{"C":[ts],"R":2}])
        with self.assertRaises(ValueError):run_asset([{"S":[{"N":"G0"},{"N":"M0"}],"C":[ts],"R":2}])
    def test_http_error_fails_before_parse(self):
        with self.assertRaises(RuntimeError):run_asset([],RuntimeError("HTTP error"))
    def test_error_in_ok_response_is_named(self):
        with self.assertRaisesRegex(ValueError,"no weekly rows.*ModelNotFound"):
            run_asset([],payload={"results":[{"result":{"error":{"code":"ModelNotFound"}}}]})
if __name__=="__main__":unittest.main()
