"""Run the CDC mpox/measles asset checks against an in-memory S3; no network."""
import datetime as dt
import importlib.util
import pathlib
import sys

import pandas as pd
import pytest
from dagster import build_asset_check_context
from epiweeks import Week

ROOT = pathlib.Path(__file__).resolve().parents[1] / "workflows"
sys.path.insert(0, str(ROOT / "resilient_core" / "src"))
from resilient_core.resources.minio import S3Resource  # noqa: E402
from resilient_core.utils.resilient_epi_schemas import (  # noqa: E402
    BasicEpidemiologySchema, create_statistical_extension_record)

spec = importlib.util.spec_from_file_location(
    "cdc_data_quality_checks",
    ROOT / "pathogens/src/pathogens/assets/cdc_data_quality_checks.py")
checks = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checks)

BASE = "pathogens/cdc/nndss/output/validated_epi_schema/"
FILES = {}


class FakeS3(S3Resource):
    """The real resource class, so a wrong attribute name fails here as in production."""

    def getFile(self, path="test", bucket=None):
        if path not in FILES:
            raise Exception(f"file {path} not found")
        return FILES[path]


def weeks(n=60):
    first = Week(2022, 1).startdate()
    return [first + dt.timedelta(days=7 * i) for i in range(n)]


def put(disease, drop=()):
    basic, stat = [], []
    for place in ("California", "Texas"):
        for i, day in enumerate(weeks()):
            if (place, i) in drop:
                continue
            b = BasicEpidemiologySchema.transform_from_source(
                pd.DataFrame({"Date": [day.strftime("%Y-%m-%d")], "Count": [i % 3]}), place)
            b["disease"] = disease
            basic.append(b)
            stat.append(create_statistical_extension_record(
                jurisdiction=place, date=day.strftime("%Y-%m-%d"), disease=disease,
                metric="cases", observation_type="reported", count=i % 3))
    slug = disease.lower()
    for kind, frames in (("basic", basic), ("statistical", stat)):
        FILES[f"{BASE}{slug}_usa_weekly_{kind}.csv"] = pd.concat(frames).to_csv(
            index=False, date_format="%Y-%m-%dT%H:%M:%SZ").encode()


def run(check):
    s3 = FakeS3(S3_BUCKET="b", S3_ADDRESS="a", S3_PORT="1", S3_ACCESS_KEY="k", S3_SECRET_KEY="s")
    return check(build_asset_check_context(resources={"s3": s3}))


COMPLETENESS = [
    ("Mpox", checks.check_mpox_weekly_completeness),
    ("Mpox", checks.check_mpox_statistical_extension_completeness),
    ("Measles", checks.check_measles_weekly_completeness),
    ("Measles", checks.check_measles_statistical_extension_completeness),
]
ZEROS = [
    ("Mpox", checks.check_mpox_zero_counts_preserved),
    ("Measles", checks.check_measles_zero_counts_preserved),
]


@pytest.fixture(autouse=True)
def clean():
    FILES.clear()


@pytest.mark.parametrize("disease,check", COMPLETENESS + ZEROS)
def test_complete_data_passes(disease, check):
    put(disease)
    result = run(check)
    assert result.passed, result.description


@pytest.mark.parametrize("disease,check", COMPLETENESS)
def test_missing_week_is_named(disease, check):
    put(disease, drop={("Texas", 50)})
    result = run(check)
    assert not result.passed
    assert result.metadata["missing_weeks_count"].value == 1
    assert "Texas" in result.description and str(weeks()[50]) in result.description


@pytest.mark.parametrize("disease,check", COMPLETENESS + ZEROS)
def test_missing_file_reports_instead_of_crashing(disease, check):
    result = run(check)
    assert not result.passed
    assert "Could not load data" in result.description
