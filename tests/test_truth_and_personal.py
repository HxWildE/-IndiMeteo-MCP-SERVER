"""
Focused tests for IndiMeteo's Truth-Checker (CPCB NAQI, WAQI divergence, flatline detection),
Personal Exposure tools (profile, outdoor window, exposure log/report), dynamic fallback fix,
stderr logging, and HTTP /health + /refresh + optional SSE Bearer auth routes.
"""

from __future__ import annotations
import logging
import sys
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pandas as pd
import pytest
from starlette.testclient import TestClient

from aqi_pipeline.anomaly import AQIAnomalyDetector
from aqi_pipeline.config import get_config
from aqi_pipeline.db_compat import adapt_query, get_backend, is_postgres_url, normalize_postgres_url
from aqi_pipeline.load import AQILoader
from aqi_pipeline.logging_config import setup_logger
from aqi_pipeline.mcp_server import (
    assess_who_health_exposure,
    build_sse_app,
    explain_aqi_discrepancy,
    find_best_outdoor_window,
    get_city_aqi_adaptive,
    get_exposure_report,
    get_national_aqi_standing,
    log_outdoor_exposure,
    set_user_profile,
)
from aqi_pipeline.transform import AQITransformer, calculate_cpcb_naqi, get_cpcb_category


def _seed_temp_db(tmp_path, monkeypatch):
    """Creates an isolated SQLite DB seeded with clean observations and wires AQI_DB_PATH."""
    db_file = tmp_path / "indimeteo_test.db"
    monkeypatch.setenv("AQI_DB_PATH", str(db_file))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.delenv("WAQI_API_TOKEN", raising=False)

    cfg = get_config(db_path=db_file, execution_mode="fixture")
    transformer = AQITransformer(cfg)
    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    prev = now - timedelta(hours=24)

    payloads = [
        {
            "latitude": 28.6139,
            "longitude": 77.2090,
            "current": {
                "time": (prev + timedelta(hours=5, minutes=30)).strftime("%Y-%m-%dT%H:%M"),
                "pm2_5": 100.0,
                "pm10": 180.0,
                "carbon_monoxide": 1200.0,
                "nitrogen_dioxide": 45.0,
                "sulphur_dioxide": 12.0,
                "ozone": 40.0,
                "us_aqi": 170.0,
            },
            "_metadata": {"city": "New Delhi", "source": "fixture", "extracted_at_utc": prev.isoformat()},
        },
        {
            "latitude": 28.6139,
            "longitude": 77.2090,
            "current": {
                "time": (now + timedelta(hours=5, minutes=30)).strftime("%Y-%m-%dT%H:%M"),
                "pm2_5": 150.0,
                "pm10": 260.0,
                "carbon_monoxide": 2200.0,
                "nitrogen_dioxide": 95.0,
                "sulphur_dioxide": 18.0,
                "ozone": 52.0,
                "us_aqi": 200.0,
            },
            "_metadata": {"city": "New Delhi", "source": "fixture", "extracted_at_utc": now.isoformat()},
        },
    ]
    res = transformer.transform_all(payloads)
    loader = AQILoader(cfg)
    loader.load_observations(res.accepted)
    return db_file, cfg, loader


def test_cpcb_naqi_breakpoints_and_co_conversion():
    # Good air
    good = calculate_cpcb_naqi(pm2_5=15.0, pm10=30.0, nitrogen_dioxide=10.0, carbon_monoxide=500.0)
    assert good["cpcb_category"] == "Good"
    assert good["cpcb_naqi"] == 30

    # Poor/Very Poor with PM2.5 dominant
    poor = calculate_cpcb_naqi(pm2_5=150.0, pm10=200.0, carbon_monoxide=1500.0)
    assert poor["cpcb_category"] == "Very Poor"
    assert poor["dominant_pollutant"] == "pm2_5"
    assert 301 <= poor["cpcb_naqi"] <= 400

    # Missing all inputs
    empty = calculate_cpcb_naqi()
    assert empty["cpcb_naqi"] is None
    assert empty["cpcb_category"] == "Unavailable"
    assert get_cpcb_category(420) == "Severe"


def test_db_compat_helpers():
    assert is_postgres_url("postgres://user:pass@host/db")
    assert is_postgres_url("postgresql://user:pass@host/db")
    assert not is_postgres_url("sqlite:///aqi.db")
    assert normalize_postgres_url("postgres://u:p@h/db") == "postgresql://u:p@h/db"
    assert get_backend("") == "sqlite"
    assert get_backend("postgresql://u:p@h/db") == "postgres"
    assert adapt_query("SELECT * FROM t WHERE a = ? AND b = ?", "postgres") == "SELECT * FROM t WHERE a = %s AND b = %s"


def test_logger_writes_to_stderr():
    logger_name = "aqi_pipeline.test_stderr_check"
    base_logger = logging.getLogger(logger_name)
    base_logger.handlers.clear()
    setup_logger(logger_name)
    assert len(base_logger.handlers) == 1
    assert base_logger.handlers[0].stream is sys.stderr


def test_flatline_sensor_detection():
    rows = [
        {"city": "Delhi", "timestamp_utc": f"2026-12-01T0{i}:00:00+00:00", "pm2_5": 111.0}
        for i in range(6)
    ] + [
        {"city": "Mumbai", "timestamp_utc": f"2026-12-01T0{i}:00:00+00:00", "pm2_5": 40.0 + i}
        for i in range(6)
    ]
    df = pd.DataFrame(rows)
    flagged = AQIAnomalyDetector().detect_flatline_sensors(df, min_consecutive=6)
    assert "Delhi" in flagged
    assert flagged["Delhi"]["stuck_value_pm2_5"] == 111.0
    assert "Mumbai" not in flagged


def test_national_standing_returns_dual_scales_and_24h_delta(tmp_path, monkeypatch):
    _seed_temp_db(tmp_path, monkeypatch)
    res = get_national_aqi_standing("New Delhi")
    assert "error" not in res
    assert res["us_epa_aqi"] == 200.0
    assert res["us_epa_category"] == "Unhealthy"
    assert res["cpcb_naqi"] is not None
    assert res["cpcb_category"] == "Very Poor"
    assert res["24h_pm25_spike_percent"] == 50.0
    assert res["comparison_hours_apart"] == 24.0


def test_who_exposure_checks_no2_and_personal_threshold(tmp_path, monkeypatch):
    _seed_temp_db(tmp_path, monkeypatch)
    set_user_profile(home_city="New Delhi", sensitivity_group="asthma", pm25_alert_threshold=80.0, user_id="u1")
    res = assess_who_health_exposure("New Delhi", vulnerable_cohort=False, user_id="u1")
    assert res["current_no2"] == "95.0 µg/m³"
    assert res["effective_vulnerable_cohort"] is True
    assert res["exceeds_personal_threshold"] is True
    assert "STRICT CLINICAL AVOIDANCE" in res["clinical_precaution"]


def test_explain_discrepancy_modeled_only_and_with_ground(tmp_path, monkeypatch):
    _, _, loader = _seed_temp_db(tmp_path, monkeypatch)
    # Modeled only first
    modeled_res = explain_aqi_discrepancy("New Delhi")
    assert modeled_res["confidence"] == "MEDIUM_MODELED_ONLY"
    assert modeled_res["ground_station_waqi"] is None

    # Seed a cached fresh WAQI ground station reading with high divergence
    loader.load_ground_station_observation(
        {
            "city": "New Delhi",
            "source_name": "waqi_ground_station",
            "station_name": "Anand Vihar, Delhi",
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "pm2_5": 320.0,
            "pm10": 240.0,
            "carbon_monoxide": None,
            "nitrogen_dioxide": 60.0,
            "sulphur_dioxide": None,
            "ozone": None,
            "provider_aqi": 350.0,
            "raw_url": "https://aqicn.org/city/delhi/anand-vihar/",
            "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
        }
    )
    div_res = explain_aqi_discrepancy("New Delhi")
    assert div_res["confidence"] == "LOW_HIGH_DIVERGENCE"
    assert div_res["ground_station_waqi"]["station_name"] == "Anand Vihar, Delhi"
    assert div_res["aqi_percent_divergence"] > 35.0


def test_personal_profile_log_and_exposure_report(tmp_path, monkeypatch):
    _seed_temp_db(tmp_path, monkeypatch)
    p = set_user_profile(home_city="New Delhi", work_city="Noida", sensitivity_group="general", pm25_alert_threshold=100.0, user_id="harsh")
    assert p["status"] == "saved"

    log_res = log_outdoor_exposure(city="New Delhi", duration_minutes=40, activity="running", user_id="harsh")
    assert log_res["status"] == "logged"
    assert log_res["pm2_5_ug_m3"] == 150.0

    report = get_exposure_report(days=7, user_id="harsh")
    assert report["total_sessions"] == 1
    assert report["total_outdoor_minutes"] == 40
    assert report["sessions_above_personal_threshold"] == 1


def test_get_city_aqi_adaptive_fallback_fixed(tmp_path, monkeypatch):
    _seed_temp_db(tmp_path, monkeypatch)
    fake_hourly = [
        {
            "latitude": 18.5204,
            "longitude": 73.8567,
            "current": {
                "time": "2026-12-30T10:00",
                "pm2_5": 42.0,
                "pm10": 80.0,
                "carbon_monoxide": 600.0,
                "nitrogen_dioxide": 25.0,
                "sulphur_dioxide": 8.0,
                "ozone": 40.0,
                "us_aqi": 112.0,
            },
            "_metadata": {
                "city": "Pune",
                "state": "Maharashtra",
                "zone": None,
                "source": "open-meteo-air-quality-api-hourly",
                "extracted_at_utc": datetime.now(timezone.utc).isoformat(),
            },
        }
    ]
    with patch("aqi_pipeline.mcp_server.AQIExtractor.fetch_city_dynamic", return_value=fake_hourly):
        res = get_city_aqi_adaptive("Pune")
    assert "error" not in res
    assert res["source"] == "on_demand_backfill"
    assert res["city"] == "Pune"
    assert res["records_ingested"] == 1
    assert res["cpcb_category"] == "Satisfactory"

    # Second call hits local DB cache!
    cached = get_city_aqi_adaptive("Pune")
    assert cached["source"] == "local_cache_hit"


def test_find_best_outdoor_window(tmp_path, monkeypatch):
    _seed_temp_db(tmp_path, monkeypatch)
    base = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
    fake_forecast = []
    for i, pm in enumerate([120.0, 95.0, 38.0, 140.0]):
        ts = (base + timedelta(hours=i + 5, minutes=30)).strftime("%Y-%m-%dT%H:%M")
        fake_forecast.append(
            {
                "latitude": 28.6139,
                "longitude": 77.2090,
                "current": {
                    "time": ts,
                    "pm2_5": pm,
                    "pm10": pm * 1.6,
                    "us_aqi": 120.0,
                },
                "_metadata": {"city": "New Delhi", "source": "forecast", "extracted_at_utc": base.isoformat()},
            }
        )
    with patch("aqi_pipeline.mcp_server.AQIExtractor.fetch_city_forecast_hourly", return_value=fake_forecast):
        res = find_best_outdoor_window("New Delhi", hours_ahead=24, activity="running")
    assert "error" not in res
    assert res["best_window"]["pm2_5_ug_m3"] == 38.0
    assert res["worst_window_to_avoid"]["pm2_5_ug_m3"] == 140.0


def test_http_health_refresh_and_optional_sse_auth(tmp_path, monkeypatch):
    _seed_temp_db(tmp_path, monkeypatch)
    monkeypatch.delenv("REFRESH_SECRET", raising=False)
    monkeypatch.delenv("MCP_AUTH_TOKEN", raising=False)

    client = TestClient(build_sse_app(host="0.0.0.0"))
    r_root = client.get("/")
    assert r_root.status_code == 200
    assert r_root.json()["backend"] == "sqlite"

    r_health = client.get("/health")
    assert r_health.status_code == 200
    assert r_health.json()["status"] == "ok"
    assert r_health.json()["observations_count"] == 2

    # Without REFRESH_SECRET set, /refresh refuses with 503
    r_ref_disabled = client.post("/refresh")
    assert r_ref_disabled.status_code == 503

    # With REFRESH_SECRET set, wrong secret returns 401
    monkeypatch.setenv("REFRESH_SECRET", "supersecret")
    r_ref_unauth = client.post("/refresh", headers={"X-Refresh-Secret": "wrong"})
    assert r_ref_unauth.status_code == 401

    # With MCP_AUTH_TOKEN set, /health stays public while /sse and /mcp require Bearer token
    monkeypatch.setenv("MCP_AUTH_TOKEN", "my-mcp-token")
    with TestClient(build_sse_app(host="0.0.0.0")) as auth_client:
        assert auth_client.get("/health").status_code == 200
        assert auth_client.head("/health").status_code == 200
        assert auth_client.get("/sse").status_code == 401
        assert auth_client.post("/mcp", json={}).status_code == 401

        # Authenticated Streamable HTTP initialize handshake works on /mcp
        init_resp = auth_client.post(
            "/mcp",
            headers={
                "Authorization": "Bearer my-mcp-token",
                "Accept": "application/json, text/event-stream",
            },
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": {"name": "pytest", "version": "1.0"},
                },
            },
        )
        assert init_resp.status_code == 200
        assert "IndiMeteo" in init_resp.text
