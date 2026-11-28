"""
Unit and Integration Tests for IndiMeteo MCP Server Tools.
"""

import os
import pytest
from aqi_pipeline.mcp_server import (
    get_national_aqi_standing,
    audit_sensor_reliability,
    assess_who_health_exposure,
    compare_regional_zones,
    get_raw_city_observation_payload,
    get_city_aqi_adaptive,
)


def test_mcp_get_national_aqi_standing_success():
    """Verify official CPCB category and metrics retrieval for a monitored city."""
    res = get_national_aqi_standing("New Delhi")
    assert "error" not in res
    assert res["city"] == "New Delhi"
    assert "cpcb_category" in res
    assert "pm2_5" in res
    assert res["pm2_5"] is not None
    assert "provider_aqi" in res


def test_mcp_get_national_aqi_standing_unknown_city():
    """Verify graceful error reporting when a city is not monitored."""
    res = get_national_aqi_standing("UnknownCityXYZ")
    assert "error" in res
    assert "not found" in res["error"]


def test_mcp_audit_sensor_reliability():
    """Verify Isolation Forest and optical inversion integrity audit."""
    res = audit_sensor_reliability("New Delhi")
    assert "error" not in res
    assert res["city"] == "New Delhi"
    assert "is_sensor_trustworthy" in res
    assert "anomaly_score" in res
    assert "diagnostic_verdict" in res
    assert "optical_inversion_detected" in res


def test_mcp_assess_who_health_exposure():
    """Verify WHO 2021 threshold calculation and clinical advice."""
    res_general = assess_who_health_exposure("New Delhi", vulnerable_cohort=False)
    assert "error" not in res_general
    assert res_general["city"] == "New Delhi"
    assert "who_exceedance_multiplier" in res_general
    assert "clinical_precaution" in res_general

    res_vulnerable = assess_who_health_exposure("New Delhi", vulnerable_cohort=True)
    assert "error" not in res_vulnerable
    # Vulnerable cohort advice should be stricter
    assert "CLINICAL" in res_vulnerable["clinical_precaution"] or "indoors" in res_vulnerable["clinical_precaution"]


def test_mcp_compare_regional_zones():
    """Verify macro-zonal aggregation and meteorological takeaway."""
    res = compare_regional_zones()
    assert "zones" in res
    assert len(res["zones"]) > 0
    assert "meteorological_takeaway" in res


def test_mcp_get_raw_city_observation_payload():
    """Verify full raw observation payload dictionary retrieval."""
    res = get_raw_city_observation_payload("Bengaluru")
    assert "error" not in res
    assert res["city"] == "Bengaluru"
    assert "pm2_5" in res
    assert "pm10" in res
    assert "timestamp_utc" in res


def test_mcp_get_city_aqi_adaptive_cache_hit():
    """Verify fast 2ms cache-hit path for an already monitored city."""
    res = get_city_aqi_adaptive("Mumbai")
    assert "error" not in res
    assert res["city"] == "Mumbai"
    assert res["source"] == "local_cache_hit"
