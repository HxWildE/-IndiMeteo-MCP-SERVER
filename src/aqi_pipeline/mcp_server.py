"""
IndiMeteo: Truth-Checked Indian Air Quality Intelligence & Personal Exposure MCP Server.

An open Model Context Protocol (MCP) server exposing:
- Dual-scale telemetry (real Indian CPCB NAQI + US EPA AQI, clearly labeled)
- Cross-source truth checking (Open-Meteo modeled vs WAQI ground stations)
- Unsupervised Isolation Forest, optical inversion, and stuck-sensor diagnostics
- WHO 2021 clinical exposure checks (PM2.5 & NO2)
- Personalized outdoor window planning, user health profiles, and exposure logs
- Dual database backend: local SQLite (default) or Neon PostgreSQL (DATABASE_URL)
- Dual transport: stdio (local AI clients) or SSE + /health + /refresh (cloud hosting)
"""

from __future__ import annotations
import hmac
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

try:
    from mcp.server.mcpserver import MCPServer as FastMCP
except ImportError:
    from mcp.server.fastmcp import FastMCP

from starlette.requests import Request
from starlette.responses import JSONResponse, Response

# Ensure local source directory is importable
current_dir = os.path.dirname(os.path.abspath(__file__))
src_dir = os.path.dirname(current_dir)
if src_dir not in sys.path:
    sys.path.insert(0, src_dir)

from aqi_pipeline.analytics import AQIAnalytics
from aqi_pipeline.anomaly import AQIAnomalyDetector
from aqi_pipeline.config import DEFAULT_INDIAN_CITIES, PipelineConfig, get_config
from aqi_pipeline.db_compat import fetch_all_dicts, fetch_one_dict, get_backend
from aqi_pipeline.extract import AQIExtractor
from aqi_pipeline.load import AQILoader
from aqi_pipeline.pipeline import AQIPipeline
from aqi_pipeline.transform import AQITransformer, calculate_cpcb_naqi

WHO_PM25_LIMIT = 15.0  # µg/m³ (WHO 2021 24-hour guideline)
WHO_NO2_LIMIT = 25.0   # µg/m³ (WHO 2021 24-hour guideline)

# Initialize FastMCP / MCPServer instance
mcp = FastMCP(
    "IndiMeteo",
    instructions=(
        "IndiMeteo provides truth-checked Indian air quality telemetry (both estimated CPCB NAQI "
        "and US EPA AQI), cross-source divergence audits (modeled vs ground station), "
        "sensor anomaly detection (Isolation Forest, optical inversion, flatline detection), "
        "WHO 2021 health exposure advice (PM2.5 & NO2), and personalized outdoor window planning."
    ),
)


def _resolve_sqlite_path(explicit_path: Optional[str] = None) -> str:
    """Resolves the SQLite database file path."""
    env_path = os.getenv("AQI_DB_PATH")
    if explicit_path:
        return os.path.abspath(explicit_path)
    if env_path:
        return os.path.abspath(env_path)

    candidates = [
        os.path.join(os.getcwd(), "aqi_india.db"),
        os.path.join(os.path.dirname(os.path.dirname(current_dir)), "aqi_india.db"),
        "aqi_india.db",
    ]
    for p in candidates:
        if os.path.exists(p):
            return os.path.abspath(p)
    return os.path.abspath("aqi_india.db")


def _runtime_config() -> PipelineConfig:
    """Builds runtime config reflecting current environment variables."""
    overrides: Dict[str, Any] = {}
    if not os.getenv("AQI_DB_PATH"):
        overrides["db_path"] = Path(_resolve_sqlite_path())
    return get_config(**overrides)


def _query_all(sql: str, params: tuple = (), *, readonly: bool = True) -> List[Dict[str, Any]]:
    cfg = _runtime_config()
    return fetch_all_dicts(
        sql,
        params,
        db_path=str(cfg.db_path),
        database_url=cfg.database_url,
        readonly=readonly,
    )


def _query_one(sql: str, params: tuple = (), *, readonly: bool = True) -> Optional[Dict[str, Any]]:
    cfg = _runtime_config()
    return fetch_one_dict(
        sql,
        params,
        db_path=str(cfg.db_path),
        database_url=cfg.database_url,
        readonly=readonly,
    )


def _parse_iso_utc(ts: Optional[str]) -> Optional[datetime]:
    if not ts:
        return None
    try:
        clean = ts.replace("Z", "+00:00")
        dt = datetime.fromisoformat(clean)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


def _compute_24h_delta(city_rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Finds the observation closest to 24 hours prior to the latest row and computes PM2.5 delta."""
    if len(city_rows) < 2:
        return {"delta_percent": None, "comparison_hours_apart": None}

    latest = city_rows[0]
    curr_pm25 = latest.get("pm2_5")
    latest_dt = _parse_iso_utc(latest.get("timestamp_utc"))
    if curr_pm25 is None or latest_dt is None:
        return {"delta_percent": None, "comparison_hours_apart": None}

    target_dt = latest_dt - timedelta(hours=24)
    best_row = None
    best_diff = None
    for row in city_rows[1:]:
        row_dt = _parse_iso_utc(row.get("timestamp_utc"))
        if row_dt is None or row.get("pm2_5") is None:
            continue
        diff = abs((row_dt - target_dt).total_seconds())
        if best_diff is None or diff < best_diff:
            best_diff = diff
            best_row = row

    if best_row is None or not best_row.get("pm2_5"):
        return {"delta_percent": None, "comparison_hours_apart": None}

    prev_pm25 = float(best_row["pm2_5"])
    prev_dt = _parse_iso_utc(best_row.get("timestamp_utc"))
    hours_apart = round((latest_dt - prev_dt).total_seconds() / 3600.0, 1) if prev_dt else None
    if prev_pm25 <= 0:
        return {"delta_percent": None, "comparison_hours_apart": hours_apart}

    delta_pct = round(((float(curr_pm25) - prev_pm25) / prev_pm25) * 100.0, 1)
    return {"delta_percent": delta_pct, "comparison_hours_apart": hours_apart}


@mcp.tool()
def get_national_aqi_standing(city: str) -> Dict[str, Any]:
    """
    Fetches the latest air quality standing for an Indian city, returning both
    estimated Indian CPCB National AQI (NAQI) computed from pollutant breakpoints
    and the provider's US EPA AQI, plus pollutant concentrations and ~24h PM2.5 change.

    Args:
        city: Name of the Indian metropolitan city (e.g., 'New Delhi', 'Mumbai', 'Bengaluru').
    """
    clean_city = city.strip().title()
    rows = _query_all(
        """
        SELECT city, timestamp_local, timestamp_utc, pm2_5, pm10, carbon_monoxide,
               nitrogen_dioxide, sulphur_dioxide, ozone, provider_aqi, aqi_category, data_source
        FROM aqi_observations
        WHERE LOWER(city) = LOWER(?)
        ORDER BY timestamp_utc DESC
        LIMIT 48;
        """,
        (clean_city,),
    )

    if not rows:
        return {
            "error": (
                f"City '{city}' not found in active telemetry network. "
                "Use get_city_aqi_adaptive for on-demand fetch."
            )
        }

    latest = rows[0]
    cpcb = calculate_cpcb_naqi(
        pm2_5=latest.get("pm2_5"),
        pm10=latest.get("pm10"),
        nitrogen_dioxide=latest.get("nitrogen_dioxide"),
        sulphur_dioxide=latest.get("sulphur_dioxide"),
        carbon_monoxide=latest.get("carbon_monoxide"),
        ozone=latest.get("ozone"),
    )
    delta_info = _compute_24h_delta(rows)

    return {
        "city": latest["city"],
        "timestamp_ist": latest["timestamp_local"],
        "cpcb_naqi": cpcb["cpcb_naqi"],
        "cpcb_category": cpcb["cpcb_category"],
        "cpcb_dominant_pollutant": cpcb["dominant_pollutant"],
        "cpcb_averaging_basis": "instantaneous_estimate_from_hourly_concentrations",
        "us_epa_aqi": latest["provider_aqi"],
        "us_epa_category": latest["aqi_category"],
        "provider_aqi": latest["provider_aqi"],
        "pm2_5": latest["pm2_5"],
        "pm10": latest["pm10"],
        "carbon_monoxide": latest["carbon_monoxide"],
        "nitrogen_dioxide": latest["nitrogen_dioxide"],
        "sulphur_dioxide": latest["sulphur_dioxide"],
        "ozone": latest["ozone"],
        "24h_pm25_spike_percent": delta_info["delta_percent"],
        "comparison_hours_apart": delta_info["comparison_hours_apart"],
        "data_source": latest.get("data_source"),
        "data_integrity": "Verified by IndiMeteo Quarantine Engine",
    }


@mcp.tool()
def audit_sensor_reliability(city: str) -> Dict[str, Any]:
    """
    Runs unsupervised Isolation Forest multivariate outlier detection across 6 pollutants,
    checks physical optical inversion laws (PM2.5 > 1.05 * PM10), and checks for
    frozen/stuck flatline sensors to determine if telemetry is trustworthy.

    Args:
        city: Indian city name to audit for instrumentation faults or extreme spikes.
    """
    analytics = AQIAnalytics(_runtime_config())
    df = analytics.get_all_observations_df()

    if df.empty or len(df) < 2:
        return {"error": "Insufficient historical data available for ML anomaly modeling."}

    detector = AQIAnomalyDetector(contamination=0.10)
    scored_df = detector.detect_anomalies(df)
    flatlines = detector.detect_flatline_sensors(df, min_consecutive=6)

    city_rows = scored_df[scored_df["city"].str.lower() == city.strip().lower()]
    if city_rows.empty:
        return {"error": f"No telemetry available to audit for city '{city}'."}

    latest = city_rows.iloc[-1]
    city_name = str(latest["city"])
    is_anomaly = bool(latest["is_anomaly"])
    flatline_info = flatlines.get(city_name)
    is_trustworthy = (not is_anomaly) and (flatline_info is None)

    verdict = str(latest["anomaly_reason"])
    if flatline_info is not None:
        verdict = (
            f"Stuck/Flatline Sensor: identical PM2.5={flatline_info['stuck_value_pm2_5']} "
            f"across {flatline_info['consecutive_identical_readings']} consecutive readings"
        )

    raw_contrib = latest.get("top_contributor")
    contrib = None if (raw_contrib is None or (isinstance(raw_contrib, float) and raw_contrib != raw_contrib)) else raw_contrib

    return {
        "city": city_name,
        "is_sensor_trustworthy": is_trustworthy,
        "anomaly_score": float(latest["anomaly_score"]),
        "diagnostic_verdict": verdict,
        "primary_culprit_pollutant": contrib,
        "optical_inversion_detected": "PM2.5 > PM10" in str(latest["anomaly_reason"]),
        "flatline_sensor_detected": flatline_info is not None,
        "guidance": (
            "Sensor reading is mathematically consistent with regional multi-pollutant distributions."
            if is_trustworthy
            else "Reading flagged as outlier, optical inversion, or stuck flatline. Verify against another source."
        ),
    }


@mcp.tool()
def assess_who_health_exposure(
    city: str,
    vulnerable_cohort: bool = False,
    user_id: str = "default",
) -> Dict[str, Any]:
    """
    Evaluates current city pollutant levels against WHO 2021 Global Air Quality Guidelines
    (PM2.5 > 15 µg/m³ and NO2 > 25 µg/m³ 24h limits) and any saved user profile threshold,
    returning tailored clinical precautions.

    Args:
        city: Name of the Indian city.
        vulnerable_cohort: Set True for children, elderly, or asthmatics.
        user_id: Optional user profile ID for personalized alert thresholds.
    """
    data = _query_one(
        "SELECT * FROM aqi_observations WHERE LOWER(city) = LOWER(?) ORDER BY timestamp_utc DESC LIMIT 1;",
        (city.strip(),),
    )
    if not data:
        return {"error": f"City '{city}' not found."}

    # Check optional user profile for sensitivity settings
    profile = None
    try:
        profile = _query_one("SELECT * FROM user_profiles WHERE user_id = ?;", (user_id.strip(),))
    except Exception:
        profile = None

    effective_vulnerable = vulnerable_cohort or (
        profile is not None and str(profile.get("sensitivity_group", "general")).lower() != "general"
    )
    custom_threshold = float(profile["pm25_alert_threshold"]) if profile and profile.get("pm25_alert_threshold") is not None else None

    curr_pm25 = float(data["pm2_5"]) if data.get("pm2_5") is not None else 0.0
    curr_no2 = float(data["nitrogen_dioxide"]) if data.get("nitrogen_dioxide") is not None else None

    pm25_exceedance = round(curr_pm25 / WHO_PM25_LIMIT, 1) if curr_pm25 > 0 else 0.0
    no2_exceedance = round(curr_no2 / WHO_NO2_LIMIT, 1) if curr_no2 and curr_no2 > 0 else None
    worst_exceedance = max(pm25_exceedance, no2_exceedance or 0.0)

    if worst_exceedance > 10.0:
        risk_tier = "HAZARDOUS_EMERGENCY"
    elif worst_exceedance > 4.0:
        risk_tier = "SEVERE_EXPOSURE"
    elif worst_exceedance > 1.0:
        risk_tier = "MODERATE_EXPOSURE"
    else:
        risk_tier = "SAFE_MEETS_WHO"

    if risk_tier in ("SEVERE_EXPOSURE", "HAZARDOUS_EMERGENCY"):
        if effective_vulnerable:
            advice = (
                "STRICT CLINICAL AVOIDANCE: Children, asthmatics, and cardiovascular patients "
                "must remain strictly indoors. Run HEPA filtration units. Zero outdoor aerobic exertion."
            )
        else:
            advice = (
                "Limit prolonged outdoor exertion. Wear a tightly-fitted N95/FFP2 respirator outdoors "
                "and shift exercise indoors until levels fall."
            )
    elif risk_tier == "MODERATE_EXPOSURE":
        advice = (
            "Sensitive groups should reduce heavy outdoor exertion; healthy adults can proceed with caution."
            if effective_vulnerable
            else "Acceptable for short outdoor activity; avoid peak traffic corridors if sensitive."
        )
    else:
        advice = "Ambient concentrations align with WHO 2021 24-hour guidelines."

    exceeds_personal = (curr_pm25 > custom_threshold) if custom_threshold is not None else None

    return {
        "city": data["city"],
        "who_pm25_guideline_threshold": f"{WHO_PM25_LIMIT} µg/m³",
        "current_pm25": f"{curr_pm25} µg/m³",
        "who_exceedance_multiplier": f"{pm25_exceedance}x above WHO PM2.5 safety threshold",
        "who_no2_guideline_threshold": f"{WHO_NO2_LIMIT} µg/m³",
        "current_no2": f"{curr_no2} µg/m³" if curr_no2 is not None else "Unavailable",
        "who_no2_exceedance_multiplier": (
            f"{no2_exceedance}x above WHO NO2 safety threshold" if no2_exceedance is not None else "Unavailable"
        ),
        "exposure_risk_tier": risk_tier,
        "personal_threshold_pm25": custom_threshold,
        "exceeds_personal_threshold": exceeds_personal,
        "effective_vulnerable_cohort": effective_vulnerable,
        "clinical_precaution": advice,
    }


@mcp.tool()
def explain_aqi_discrepancy(city: str) -> Dict[str, Any]:
    """
    Truth-Checker tool: compares Open-Meteo modeled air quality against real ground
    station data (WAQI/AQICN, if configured via WAQI_API_TOKEN or cached in DB),
    and compares US EPA vs Indian CPCB NAQI scales to explain why different apps disagree.

    Args:
        city: Indian city name (e.g., 'New Delhi', 'Mumbai', 'Bengaluru').
    """
    clean_city = city.strip().title()
    modeled = _query_one(
        """
        SELECT * FROM aqi_observations
        WHERE LOWER(city) = LOWER(?)
        ORDER BY timestamp_utc DESC
        LIMIT 1;
        """,
        (clean_city,),
    )
    if not modeled:
        return {"error": f"City '{city}' not found in DB. Call get_city_aqi_adaptive first."}

    cpcb = calculate_cpcb_naqi(
        pm2_5=modeled.get("pm2_5"),
        pm10=modeled.get("pm10"),
        nitrogen_dioxide=modeled.get("nitrogen_dioxide"),
        sulphur_dioxide=modeled.get("sulphur_dioxide"),
        carbon_monoxide=modeled.get("carbon_monoxide"),
        ozone=modeled.get("ozone"),
    )
    us_aqi = modeled.get("provider_aqi")

    # 1. Try cached ground observation first
    ground = None
    try:
        ground = _query_one(
            """
            SELECT * FROM ground_station_observations
            WHERE LOWER(city) = LOWER(?)
            ORDER BY timestamp_utc DESC
            LIMIT 1;
            """,
            (clean_city,),
        )
    except Exception:
        ground = None

    # 2. If token configured and no recent cached ground row (< 60m), fetch live & cache
    cfg = _runtime_config()
    need_live_ground = cfg.waqi_api_token is not None
    if ground is not None:
        fetched_dt = _parse_iso_utc(ground.get("fetched_at_utc"))
        if fetched_dt and (datetime.now(timezone.utc) - fetched_dt).total_seconds() < 3600:
            need_live_ground = False

    if need_live_ground:
        extractor = AQIExtractor(cfg)
        live_ground = extractor.fetch_ground_station_waqi(clean_city)
        if live_ground:
            try:
                AQILoader(cfg).load_ground_station_observation(live_ground)
            except Exception:
                pass
            ground = live_ground

    scale_gap = (
        round(abs(float(cpcb["cpcb_naqi"]) - float(us_aqi)), 1)
        if cpcb["cpcb_naqi"] is not None and us_aqi is not None
        else None
    )
    reasons: List[str] = []
    if scale_gap is not None and scale_gap >= 25:
        reasons.append(
            f"SCALE_MISMATCH: Estimated CPCB NAQI ({cpcb['cpcb_naqi']}) and US EPA AQI ({us_aqi}) "
            f"differ by {scale_gap} points because India and the US use different breakpoints."
        )

    if not ground or ground.get("provider_aqi") is None:
        reasons.append(
            "MODELED_ONLY: No ground station reading cached and WAQI_API_TOKEN is not configured or unavailable."
        )
        return {
            "city": modeled["city"],
            "confidence": "MEDIUM_MODELED_ONLY",
            "modeled_open_meteo": {
                "timestamp_ist": modeled["timestamp_local"],
                "pm2_5_ug_m3": modeled["pm2_5"],
                "pm10_ug_m3": modeled["pm10"],
                "us_epa_aqi": us_aqi,
                "us_epa_category": modeled["aqi_category"],
                "estimated_cpcb_naqi": cpcb["cpcb_naqi"],
                "estimated_cpcb_category": cpcb["cpcb_category"],
            },
            "ground_station_waqi": None,
            "divergence_reasons": reasons,
            "recommendation": (
                "Add a free WAQI_API_TOKEN to unlock live ground-station cross-checking."
                if not cfg.waqi_api_token
                else "No ground reading available for this city right now; treat modeled values as regional estimate."
            ),
        }

    # Compare apples-to-apples: WAQI overall AQI (US EPA scale) vs Open-Meteo us_aqi
    g_aqi = float(ground["provider_aqi"])
    m_aqi = float(us_aqi) if us_aqi is not None else None
    pct_diff = None
    if m_aqi is not None and max(g_aqi, m_aqi) > 0:
        pct_diff = round((abs(g_aqi - m_aqi) / max(g_aqi, m_aqi)) * 100.0, 1)

    if pct_diff is None:
        confidence = "MEDIUM"
    elif pct_diff <= 15.0:
        confidence = "HIGH_SOURCES_AGREE"
        reasons.append(
            f"SOURCES_AGREE: Ground station ({g_aqi}) and Open-Meteo model ({m_aqi}) align within {pct_diff}%."
        )
    elif pct_diff <= 35.0:
        confidence = "MEDIUM_MODERATE_DIVERGENCE"
        reasons.append(
            f"MODERATE_DIVERGENCE: {pct_diff}% gap between ground station ({g_aqi}) and modeled grid ({m_aqi}), "
            "typical of local traffic/dust vs regional smoothing."
        )
    else:
        confidence = "LOW_HIGH_DIVERGENCE"
        reasons.append(
            f"LOCAL_SPIKE_OR_GRID_SMOOTHING: Large {pct_diff}% gap — ground station ({g_aqi}) vs model ({m_aqi}). "
            "Check audit_sensor_reliability before trusting either single reading."
        )

    return {
        "city": modeled["city"],
        "confidence": confidence,
        "aqi_percent_divergence": pct_diff,
        "modeled_open_meteo": {
            "timestamp_ist": modeled["timestamp_local"],
            "pm2_5_ug_m3": modeled["pm2_5"],
            "us_epa_aqi": us_aqi,
            "us_epa_category": modeled["aqi_category"],
            "estimated_cpcb_naqi": cpcb["cpcb_naqi"],
            "estimated_cpcb_category": cpcb["cpcb_category"],
        },
        "ground_station_waqi": {
            "station_name": ground.get("station_name"),
            "timestamp_utc": ground.get("timestamp_utc"),
            "waqi_aqi_us_scale": ground.get("provider_aqi"),
            "waqi_pm25_subindex_note": "WAQI iaqi.pm25 is a sub-index, not necessarily raw µg/m³",
            "waqi_pm25_subindex": ground.get("pm2_5"),
            "source_url": ground.get("raw_url"),
        },
        "divergence_reasons": reasons,
        "recommendation": (
            "For street-level exposure decisions when divergence is high, trust a healthy ground station near you "
            "and cross-check sensor reliability."
        ),
    }


@mcp.tool()
def compare_regional_zones() -> Dict[str, Any]:
    """
    Aggregates pollution telemetry across Indian geographic macro-zones
    (North, South, East, West) to explain atmospheric dispersion differences.
    """
    analytics = AQIAnalytics(_runtime_config())
    zone_df = analytics.get_zone_summary_metrics()

    return {
        "zones": zone_df.to_dict(orient="records"),
        "meteorological_takeaway": (
            "Gangetic North (Delhi, Lucknow) experiences severe winter inversion traps and stagnant winds, "
            "whereas Peninsular South (Bengaluru, Chennai) benefits from coastal breeze marine boundary layer dispersion."
        ),
    }


@mcp.tool()
def get_raw_city_observation_payload(city: str) -> Dict[str, Any]:
    """
    Returns the complete atmospheric telemetry record (PM2.5, PM10, CO, NO2,
    SO2, O3, timestamps, coordinates, and provider AQI) for an Indian city from storage.

    Args:
        city: City name.
    """
    row = _query_one(
        "SELECT * FROM aqi_observations WHERE LOWER(city) = LOWER(?) ORDER BY timestamp_utc DESC LIMIT 1;",
        (city.strip(),),
    )
    if not row:
        return {"error": f"No telemetry record found for city '{city}'"}
    return row


@mcp.tool()
def get_city_aqi_adaptive(city: str) -> Dict[str, Any]:
    """
    Read-Through Cache with On-Demand Dynamic Fallback: checks DB first (fast path).
    If the city is absent from active monitoring, resolves coordinates via Open-Meteo
    Geocoding, fetches a 7-day hourly backfill, validates through the quarantine engine,
    persists to storage (SQLite or Neon Postgres), and returns fresh metrics.

    Args:
        city: Any Indian city (e.g., 'Pune', 'Jaipur', 'Chandigarh', 'Patna').
    """
    clean_city = city.strip().title()

    # 1. Fast Cache Hit Path
    row = _query_one(
        "SELECT * FROM aqi_observations WHERE LOWER(city) = LOWER(?) ORDER BY timestamp_utc DESC LIMIT 1;",
        (clean_city,),
    )
    if row:
        row["source"] = "local_cache_hit"
        return row

    # 2. Dynamic Fallback: resolve coordinates & backfill 7 days
    try:
        cfg = _runtime_config()
        extractor = AQIExtractor(cfg)
        raw_records = extractor.fetch_city_dynamic(city=clean_city, past_days=7)
        if not raw_records:
            return {"error": f"Could not resolve geographic coordinates or live telemetry for '{city}'."}

        transformer = AQITransformer(cfg)
        trans_result = transformer.transform_all(raw_records)
        if not trans_result.accepted:
            return {"error": f"Fetched data for '{city}' failed validation checks."}

        loader = AQILoader(cfg)
        loader.load_observations(trans_result.accepted)
        if trans_result.quarantined:
            loader.load_quarantine(trans_result.quarantined)

        latest = sorted(trans_result.accepted, key=lambda r: r.timestamp_utc)[-1]
        cpcb = calculate_cpcb_naqi(
            pm2_5=latest.pm2_5,
            pm10=latest.pm10,
            nitrogen_dioxide=latest.nitrogen_dioxide,
            sulphur_dioxide=latest.sulphur_dioxide,
            carbon_monoxide=latest.carbon_monoxide,
            ozone=latest.ozone,
        )
        return {
            "city": latest.city,
            "status": "Dynamically fetched and enrolled into national telemetry database",
            "records_ingested": len(trans_result.accepted),
            "records_quarantined": len(trans_result.quarantined),
            "latest_timestamp_ist": latest.timestamp_local,
            "pm2_5": latest.pm2_5,
            "pm10": latest.pm10,
            "us_epa_aqi": latest.provider_aqi,
            "us_epa_category": latest.aqi_category,
            "cpcb_naqi": cpcb["cpcb_naqi"],
            "cpcb_category": cpcb["cpcb_category"],
            "source": "on_demand_backfill",
        }
    except Exception as exc:
        return {"error": f"Dynamic extraction failed for '{city}': {str(exc)}"}


@mcp.tool()
def find_best_outdoor_window(
    city: str,
    hours_ahead: int = 24,
    activity: str = "walking",
) -> Dict[str, Any]:
    """
    Personal Planner tool: scans upcoming hourly Open-Meteo air quality forecast
    to find the lowest-exposure outdoor window for walking, running, or commuting.

    Args:
        city: Indian city name.
        hours_ahead: Forecast horizon in hours (default 24, max 72).
        activity: Planned activity label (e.g., 'running', 'walking', 'cycling', 'commute').
    """
    clean_city = city.strip().title()
    horizon = max(3, min(int(hours_ahead), 72))

    try:
        cfg = _runtime_config()
        extractor = AQIExtractor(cfg)
        raw_hourly = extractor.fetch_city_forecast_hourly(clean_city, hours_ahead=horizon)
        if not raw_hourly:
            return {"error": f"No hourly forecast available for '{city}'."}

        transformer = AQITransformer(cfg)
        trans = transformer.transform_all(raw_hourly)
        now_utc = datetime.now(timezone.utc)
        cutoff_utc = now_utc + timedelta(hours=horizon)

        candidates = []
        for rec in trans.accepted:
            dt_utc = _parse_iso_utc(rec.timestamp_utc)
            if dt_utc is None or rec.pm2_5 is None:
                continue
            if now_utc - timedelta(minutes=30) <= dt_utc <= cutoff_utc:
                candidates.append(rec)

        if not candidates:
            return {"error": f"No upcoming forecast hours with PM2.5 found for '{city}'."}

        candidates.sort(key=lambda r: r.timestamp_utc)
        best = min(candidates, key=lambda r: float(r.pm2_5 or 9999.0))
        worst = max(candidates, key=lambda r: float(r.pm2_5 or 0.0))
        cpcb_best = calculate_cpcb_naqi(
            pm2_5=best.pm2_5,
            pm10=best.pm10,
            nitrogen_dioxide=best.nitrogen_dioxide,
            sulphur_dioxide=best.sulphur_dioxide,
            carbon_monoxide=best.carbon_monoxide,
            ozone=best.ozone,
        )

        best_pm = float(best.pm2_5 or 0.0)
        if best_pm > 90:
            action = f"Even the cleanest window is unhealthy for {activity}. Prefer indoors or wear a fitted N95."
        elif best_pm > 60:
            action = f"Moderate-to-high PM2.5 during best window. Keep {activity} brief and avoid busy roads."
        elif best_pm > 30:
            action = f"Reasonable window for {activity}; sensitive groups should keep intensity light."
        else:
            action = f"Good outdoor window for {activity}."

        return {
            "city": clean_city,
            "activity": activity,
            "hours_scanned": len(candidates),
            "best_window": {
                "timestamp_ist": best.timestamp_local,
                "pm2_5_ug_m3": best.pm2_5,
                "pm10_ug_m3": best.pm10,
                "cpcb_naqi": cpcb_best["cpcb_naqi"],
                "cpcb_category": cpcb_best["cpcb_category"],
            },
            "worst_window_to_avoid": {
                "timestamp_ist": worst.timestamp_local,
                "pm2_5_ug_m3": worst.pm2_5,
            },
            "advice": action,
        }
    except Exception as exc:
        return {"error": f"Forecast window check failed for '{city}': {str(exc)}"}


@mcp.tool()
def set_user_profile(
    home_city: str,
    work_city: str = "",
    sensitivity_group: str = "general",
    pm25_alert_threshold: float = 60.0,
    default_activity_minutes: int = 30,
    user_id: str = "default",
) -> Dict[str, Any]:
    """
    Saves a personalized user exposure profile so health alerts and reports match
    your cities, sensitivity group ('general', 'asthma', 'child', 'elderly'), and thresholds.
    """
    allowed_groups = {"general", "asthma", "child", "elderly", "cardiovascular"}
    group = sensitivity_group.strip().lower()
    if group not in allowed_groups:
        return {"error": f"sensitivity_group must be one of {sorted(allowed_groups)}"}

    threshold = max(5.0, min(float(pm25_alert_threshold), 500.0))
    mins = max(5, min(int(default_activity_minutes), 480))
    loader = AQILoader(_runtime_config())
    profile = loader.upsert_user_profile(
        user_id=user_id.strip() or "default",
        home_city=home_city.strip().title(),
        work_city=work_city.strip().title() if work_city.strip() else None,
        sensitivity_group=group,
        pm25_alert_threshold=threshold,
        default_activity_minutes=mins,
    )
    return {"status": "saved", "profile": profile}


@mcp.tool()
def log_outdoor_exposure(
    city: str,
    duration_minutes: int,
    activity: str = "walking",
    user_id: str = "default",
    notes: str = "",
) -> Dict[str, Any]:
    """
    Logs an outdoor activity session joined against the city's latest verified PM2.5 and NO2
    readings so you can track cumulative weekly/monthly exposure.
    """
    clean_city = city.strip().title()
    mins = max(1, min(int(duration_minutes), 720))

    latest = _query_one(
        "SELECT * FROM aqi_observations WHERE LOWER(city) = LOWER(?) ORDER BY timestamp_utc DESC LIMIT 1;",
        (clean_city,),
    )
    if not latest:
        return {"error": f"No telemetry found for '{city}'. Run get_city_aqi_adaptive('{city}') first."}

    pm25 = float(latest["pm2_5"]) if latest.get("pm2_5") is not None else None
    no2 = float(latest["nitrogen_dioxide"]) if latest.get("nitrogen_dioxide") is not None else None
    who_mult = round(pm25 / WHO_PM25_LIMIT, 2) if pm25 is not None else None
    now_utc = datetime.now(timezone.utc).isoformat()

    loader = AQILoader(_runtime_config())
    loader.insert_exposure_log(
        user_id=user_id.strip() or "default",
        city=latest["city"],
        activity_type=activity.strip().lower() or "walking",
        started_at_utc=now_utc,
        duration_mins=mins,
        avg_pm25=pm25,
        avg_no2=no2,
        who_multiple=who_mult,
        notes=notes.strip() or None,
    )
    return {
        "status": "logged",
        "user_id": user_id.strip() or "default",
        "city": latest["city"],
        "activity": activity.strip().lower() or "walking",
        "duration_minutes": mins,
        "pm2_5_ug_m3": pm25,
        "no2_ug_m3": no2,
        "who_pm25_multiple": who_mult,
        "logged_at_utc": now_utc,
    }


@mcp.tool()
def get_exposure_report(days: int = 7, user_id: str = "default") -> Dict[str, Any]:
    """
    Summarizes a user's logged outdoor exposure over the past N days against WHO 2021
    guidelines and their saved personal PM2.5 threshold.
    """
    uid = user_id.strip() or "default"
    lookback_days = max(1, min(int(days), 365))
    cutoff = (datetime.now(timezone.utc) - timedelta(days=lookback_days)).isoformat()

    try:
        profile = _query_one("SELECT * FROM user_profiles WHERE user_id = ?;", (uid,))
    except Exception:
        profile = None
    try:
        logs = _query_all(
            """
            SELECT * FROM exposure_logs
            WHERE user_id = ? AND started_at_utc >= ?
            ORDER BY started_at_utc DESC;
            """,
            (uid, cutoff),
        )
    except Exception:
        logs = []

    if not logs:
        return {
            "user_id": uid,
            "days": lookback_days,
            "total_sessions": 0,
            "profile": profile,
            "message": "No outdoor exposure sessions logged in this period yet.",
        }

    total_mins = sum(int(r.get("duration_mins") or 0) for r in logs)
    pm_vals = [float(r["avg_pm25"]) for r in logs if r.get("avg_pm25") is not None]
    avg_pm = round(sum(pm_vals) / len(pm_vals), 1) if pm_vals else None
    peak_pm = round(max(pm_vals), 1) if pm_vals else None
    high_sessions = sum(1 for v in pm_vals if v > WHO_PM25_LIMIT * 4)

    threshold = float(profile["pm25_alert_threshold"]) if profile and profile.get("pm25_alert_threshold") else None
    above_personal = sum(1 for v in pm_vals if threshold is not None and v > threshold) if threshold is not None else None

    return {
        "user_id": uid,
        "days": lookback_days,
        "profile": profile,
        "total_sessions": len(logs),
        "total_outdoor_minutes": total_mins,
        "avg_pm25_exposure_ug_m3": avg_pm,
        "peak_pm25_exposure_ug_m3": peak_pm,
        "sessions_above_4x_who": high_sessions,
        "sessions_above_personal_threshold": above_personal,
        "recent_sessions": logs[:10],
    }


# ---------------------------------------------------------------------------
# Custom HTTP Endpoints (Health Check for UptimeRobot & Protected Refresh)
# ---------------------------------------------------------------------------


@mcp.custom_route("/", methods=["GET", "HEAD"])
async def root_status(request: Request) -> Response:
    cfg = _runtime_config()
    return JSONResponse(
        {
            "service": "IndiMeteo MCP Server",
            "status": "ok",
            "backend": get_backend(cfg.database_url),
            "endpoints": {"sse": "/sse", "health": "/health", "refresh": "POST /refresh"},
        }
    )


@mcp.custom_route("/health", methods=["GET", "HEAD"])
async def health_check(request: Request) -> Response:
    cfg = _runtime_config()
    backend = get_backend(cfg.database_url)
    try:
        count_row = _query_one("SELECT COUNT(*) AS cnt, MAX(timestamp_utc) AS latest_utc FROM aqi_observations;")
        return JSONResponse(
            {
                "status": "ok",
                "backend": backend,
                "observations_count": int(count_row["cnt"]) if count_row else 0,
                "latest_observation_utc": count_row["latest_utc"] if count_row else None,
                "waqi_ground_enabled": bool(cfg.waqi_api_token),
                "sse_auth_enabled": bool(cfg.mcp_auth_token),
            }
        )
    except Exception as exc:
        return JSONResponse({"status": "error", "backend": backend, "detail": str(exc)}, status_code=500)


@mcp.custom_route("/refresh", methods=["POST"])
async def trigger_refresh(request: Request) -> Response:
    """
    Optional secret-protected ingestion endpoint for cron-job.org (no CI pipelines needed).
    Requires header `X-Refresh-Secret: <REFRESH_SECRET>` or `Authorization: Bearer <REFRESH_SECRET>`.
    """
    cfg = _runtime_config()
    expected = cfg.refresh_secret
    if not expected:
        return JSONResponse(
            {"error": "REFRESH_SECRET is not configured on this server."},
            status_code=503,
        )

    supplied = request.headers.get("x-refresh-secret", "")
    auth_hdr = request.headers.get("authorization", "")
    if not supplied and auth_hdr.lower().startswith("bearer "):
        supplied = auth_hdr[7:].strip()

    if not supplied or not hmac.compare_digest(supplied, expected):
        return JSONResponse({"error": "Unauthorized"}, status_code=401)

    try:
        pipeline = AQIPipeline(cfg)
        summary = pipeline.run(mode="live")

        ground_loaded = 0
        if cfg.waqi_api_token:
            extractor = AQIExtractor(cfg)
            loader = AQILoader(cfg)
            for city_name in DEFAULT_INDIAN_CITIES:
                g = extractor.fetch_ground_station_waqi(city_name)
                if g:
                    loader.load_ground_station_observation(g)
                    ground_loaded += 1

        return JSONResponse(
            {
                "status": "ok",
                "pipeline": summary,
                "ground_stations_updated": ground_loaded,
            }
        )
    except Exception as exc:
        return JSONResponse({"status": "error", "detail": str(exc)}, status_code=500)


class _OptionalBearerAuthMiddleware:
    """Protects /mcp, /sse, and /messages/ when MCP_AUTH_TOKEN is set; keeps /health and / public."""

    def __init__(self, app, token: str):
        self.app = app
        self.token = token

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            path = scope.get("path", "")
            if path.startswith("/sse") or path.startswith("/messages") or path.startswith("/mcp"):
                headers = {k.decode().lower(): v.decode() for k, v in scope.get("headers", [])}
                auth_hdr = headers.get("authorization", "")
                supplied = auth_hdr[7:].strip() if auth_hdr.lower().startswith("bearer ") else ""
                if not supplied or not hmac.compare_digest(supplied, self.token):
                    resp = JSONResponse({"error": "Unauthorized"}, status_code=401)
                    await resp(scope, receive, send)
                    return
        await self.app(scope, receive, send)


def build_sse_app(host: str = "0.0.0.0"):
    """
    Builds the Starlette ASGI app exposing:
    - Streamable HTTP at /mcp (modern MCP spec — required by Antigravity)
    - Legacy HTTP+SSE at /sse + /messages/ (backward compatible)
    - Custom routes: GET/HEAD /, GET/HEAD /health, POST /refresh
    - Optional Bearer auth when MCP_AUTH_TOKEN is set
    """
    cfg = _runtime_config()
    if hasattr(mcp, "streamable_http_app"):
        app = mcp.streamable_http_app(
            streamable_http_path="/mcp",
            stateless_http=True,
            json_response=True,
            host=host,
        )
        # Also mount legacy SSE routes (/sse and /messages/) onto the same app
        sse_only = mcp.sse_app(host=host)
        existing_paths = {getattr(r, "path", None) for r in app.router.routes}
        for route in sse_only.router.routes:
            if getattr(route, "path", None) in ("/sse", "/messages/", "/messages") and getattr(route, "path", None) not in existing_paths:
                app.router.routes.append(route)
    else:
        app = mcp.sse_app(host=host)

    if cfg.mcp_auth_token:
        return _OptionalBearerAuthMiddleware(app, cfg.mcp_auth_token)
    return app


def main() -> None:
    """Entrypoint with dual-transport switch: stdio for local AI, HTTP (/mcp + /sse) for cloud hosting."""
    is_cloud_deployment = bool(os.getenv("RENDER") or os.getenv("PORT") or os.getenv("RAILWAY_ENVIRONMENT"))

    if is_cloud_deployment:
        import uvicorn

        port = int(os.getenv("PORT", 8000))
        print(f"Starting IndiMeteo Remote MCP Server on 0.0.0.0:{port} (/mcp + /sse)...", file=sys.stderr)
        uvicorn.run(build_sse_app(host="0.0.0.0"), host="0.0.0.0", port=port)
    else:
        # Default local mode for Claude Desktop / Cursor / Antigravity
        mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
