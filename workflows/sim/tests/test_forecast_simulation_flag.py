"""Tests for the FORECAST_SIMULATION_ENABLED kill switch on the Sandiego ILI forecast."""

from __future__ import annotations

import importlib
from unittest.mock import MagicMock

import pytest
from dagster import build_sensor_context

from sim.assets import forecast_freshness, sandiego_epidemiology_forecasts as forecasts


@pytest.fixture
def restore_forecast_module():
    yield
    importlib.reload(forecasts)


def _reload_with_flag(monkeypatch, value: str):
    monkeypatch.setenv("FORECAST_SIMULATION_ENABLED", value)
    return importlib.reload(forecasts)


@pytest.mark.parametrize("value, expected", [("true", True), ("false", False), ("FALSE", False)])
def test_flag_parsing(monkeypatch, restore_forecast_module, value, expected):
    module = _reload_with_flag(monkeypatch, value)
    assert module.FORECAST_SIMULATION_ENABLED is expected


def test_simulator_asset_is_eager_when_enabled(monkeypatch, restore_forecast_module):
    module = _reload_with_flag(monkeypatch, "true")
    conditions = list(module.run_epidemic_simulation.automation_conditions_by_key.values())
    assert conditions and all(condition is not None for condition in conditions)


def test_simulator_asset_has_no_automation_when_disabled(monkeypatch, restore_forecast_module):
    module = _reload_with_flag(monkeypatch, "false")
    conditions = list(module.run_epidemic_simulation.automation_conditions_by_key.values())
    assert not any(condition is not None for condition in conditions)


def test_forecast_sensor_skips_without_touching_resources_when_disabled(monkeypatch):
    monkeypatch.setattr(forecasts, "FORECAST_SIMULATION_ENABLED", False)
    s3 = MagicMock()
    slack = MagicMock()
    context = build_sensor_context(resources={"s3": s3, "slack": slack})

    tick = forecasts.epidemiology_forecasts_sensor.evaluate_tick(context)

    assert not tick.run_requests
    assert "disabled" in tick.skip_message
    s3.listPath.assert_not_called()
    slack.get_client.assert_not_called()


def test_forecast_sensor_lists_s3_when_enabled(monkeypatch):
    monkeypatch.setattr(forecasts, "FORECAST_SIMULATION_ENABLED", True)
    s3 = MagicMock()
    s3.listPath.return_value = []
    context = build_sensor_context(resources={"s3": s3, "slack": MagicMock()})

    forecasts.epidemiology_forecasts_sensor.evaluate_tick(context)

    s3.listPath.assert_called_once()


def test_freshness_alert_skips_without_touching_resources_when_disabled(monkeypatch):
    monkeypatch.setattr(forecasts, "FORECAST_SIMULATION_ENABLED", False)
    slack = MagicMock()
    context = build_sensor_context(resources={"slack": slack})

    tick = forecast_freshness.forecast_freshness_alert_sensor.evaluate_tick(context)

    assert not tick.run_requests
    assert "disabled" in tick.skip_message
    slack.get_client.assert_not_called()
