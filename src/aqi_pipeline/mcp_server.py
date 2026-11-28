"""
IndiMeteo: National Air Quality Intelligence & Sensor Diagnostic MCP Server.

An open Model Context Protocol (MCP) server that exposes validated Indian metropolitan
air quality telemetry, unsupervised Isolation Forest sensor anomaly audits, CPCB
National AQI categorizations, and WHO clinical risk assessments to frontier AI agents.
"""

from __future__ import annotations
import os
import sys
import sqlite3
from typing import Dict, Any, List, Optional
try:
    from mcp.server.mcpserver import MCPServer as FastMCP
except ImportError:
    from mcp.server.fastmcp import FastMCP

# Ensure local source directory is importable
current_dir = os.path.dirname(os.path.abspath(__file__))
src_dir = os.path.dirname(current_dir)
if src_dir not in sys.path:
    sys.path.insert(0, src_dir)

from aqi_pipeline.analytics import AQIAnalytics
from aqi_pipeline.anomaly import AQIAnomalyDetector
from aqi_pipeline.extract import AQIExtractor
from aqi_pipeline.transform import AQITransformer
from aqi_pipeline.load import AQILoader

# Initialize FastMCP Server
mcp = FastMCP(
    "IndiMeteo",
    instructions=(
        "IndiMeteo provides verified, high-accuracy air quality telemetry, CPCB National AQI "
        "categorizations, WHO health risk exposure advisories, and unsupervised Isolation Forest "
        "sensor anomaly diagnostics for major Indian metropolitan cities."
    ),
)


def _get_ro_connection(db_path: Optional[str] = None) -> sqlite3.Connection:
    """
    Opens a strictly read-only connection to the analytical SQLite database.
    Enforces the Principle of Least Privilege: AI agents physically cannot alter or drop tables.
    """
    if db_path is None:
        # Search for aqi_india.db in current or project directory
        candidates = [
            os.path.join(os.getcwd(), "aqi_india.db"),
            os.path.join(os.path.dirname(os.path.dirname(current_dir)), "aqi_india.db"),
            "aqi_india.db",
        ]
        for p in candidates:
            if os.path.exists(p):
                db_path = p
                break
        if db_path is None:
            db_path = "aqi_india.db"

    abs_path = os.path.abspath(db_path)
    # The '?mode=ro' URI parameter forces SQLite C-engine to reject any write operation
    conn = sqlite3.connect(f"file:{abs_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    return conn


@mcp.tool()
def get_national_aqi_standing(city: str) -> Dict[str, Any]:
    """
    Fetches the latest official CPCB National Air Quality Index (NAQI) standing,
    category (Good to Severe), dominant pollutant, and 24-hour peak delta for an Indian city.
    
    Args:
        city: Name of the Indian metropolitan city (e.g., 'New Delhi', 'Mumbai', 'Bengaluru').
    """
    clean_city = city.strip().title()
    with _get_ro_connection() as conn:
        cursor = conn.cursor()
        query = """
            SELECT city, timestamp_local, pm2_5, pm10, carbon_monoxide, 
                   nitrogen_dioxide, sulphur_dioxide, ozone, provider_aqi, aqi_category
            FROM aqi_observations
            WHERE LOWER(city) = LOWER(?)
            ORDER BY timestamp_utc DESC
            LIMIT 2;
        """
        rows = cursor.execute(query, (clean_city,)).fetchall()

    if not rows:
        return {"error": f"City '{city}' not found in active telemetry network. Use get_city_aqi_adaptive for on-demand fetch."}

    latest = dict(rows[0])
    delta_pct = None
    if len(rows) > 1 and rows[1]["pm2_5"] and rows[0]["pm2_5"]:
        prev_pm25 = rows[1]["pm2_5"]
        curr_pm25 = latest["pm2_5"]
        if prev_pm25 > 0:
            delta_pct = round(((curr_pm25 - prev_pm25) / prev_pm25) * 100, 1)

    return {
        "city": latest["city"],
        "timestamp_ist": latest["timestamp_local"],
        "cpcb_category": latest["aqi_category"],
        "pm2_5": latest["pm2_5"],
        "pm10": latest["pm10"],
        "carbon_monoxide": latest["carbon_monoxide"],
        "nitrogen_dioxide": latest["nitrogen_dioxide"],
        "provider_aqi": latest["provider_aqi"],
        "24h_pm25_spike_percent": delta_pct,
        "data_integrity": "Verified by IndiMeteo Quarantine Engine",
    }


@mcp.tool()
def audit_sensor_reliability(city: str) -> Dict[str, Any]:
    """
    Executes unsupervised Isolation Forest multivariate outlier detection across 6 simultaneous
    pollutants and checks physical optical inversion laws (PM2.5 vs PM10) to determine if a sensor is trustworthy.
    
    Args:
        city: Indian city name to audit for instrumentation faults or extreme spikes.
    """
    analytics = AQIAnalytics()
    df = analytics.get_all_observations_df()

    if df.empty or len(df) < 2:
        return {"error": "Insufficient historical data available for ML anomaly modeling."}

    detector = AQIAnomalyDetector(contamination=0.10)
    scored_df = detector.detect_anomalies(df)

    city_rows = scored_df[scored_df["city"].str.lower() == city.strip().lower()]
    if city_rows.empty:
        return {"error": f"No telemetry available to audit for city '{city}'."}

    latest = city_rows.iloc[-1]
    is_anomaly = bool(latest["is_anomaly"])

    return {
        "city": latest["city"],
        "is_sensor_trustworthy": not is_anomaly,
        "anomaly_score": float(latest["anomaly_score"]),
        "diagnostic_verdict": str(latest["anomaly_reason"]),
        "primary_culprit_pollutant": latest.get("top_contributor"),
        "optical_inversion_detected": "PM2.5 > PM10" in str(latest["anomaly_reason"]),
        "guidance": (
            "Sensor reading flagged as multivariate outlier or physical optical drift. Exercise caution."
            if is_anomaly
            else "Sensor reading is mathematically consistent with regional multi-pollutant distributions."
        ),
    }


@mcp.tool()
def assess_who_health_exposure(city: str, vulnerable_cohort: bool = False) -> Dict[str, Any]:
    """
    Evaluates current city pollutant levels against World Health Organization (WHO) 
    2021 Global Air Quality Guidelines (PM2.5 > 15 µg/m³, NO2 > 25 µg/m³ 24h limit) 
    and generates clinical precautions for vulnerable cohorts (children, asthma, elderly).
    
    Args:
        city: Name of the Indian city.
        vulnerable_cohort: Set to True if assessing risk for children, elderly, or asthmatics.
    """
    with _get_ro_connection() as conn:
        row = conn.execute(
            "SELECT * FROM aqi_observations WHERE LOWER(city) = LOWER(?) ORDER BY timestamp_utc DESC LIMIT 1;",
            (city.strip(),),
        ).fetchone()

    if not row:
        return {"error": f"City '{city}' not found."}

    data = dict(row)
    WHO_PM25_LIMIT = 15.0
    WHO_NO2_LIMIT = 25.0

    curr_pm25 = data["pm2_5"] or 0.0
    pm25_exceedance = round(curr_pm25 / WHO_PM25_LIMIT, 1) if curr_pm25 > 0 else 1.0

    if pm25_exceedance > 10.0:
        risk_tier = "HAZARDOUS_EMERGENCY"
    elif pm25_exceedance > 4.0:
        risk_tier = "SEVERE_EXPOSURE"
    elif pm25_exceedance > 1.0:
        risk_tier = "MODERATE_EXPOSURE"
    else:
        risk_tier = "SAFE_MEETS_WHO"

    if risk_tier in ["SEVERE_EXPOSURE", "HAZARDOUS_EMERGENCY"]:
        if vulnerable_cohort:
            advice = (
                "STRICT CLINICAL AVOIDANCE: Children, asthmatics, and cardiovascular patients "
                "must remain strictly indoors. Run HEPA filtration units. Zero outdoor aerobic exertion."
            )
        else:
            advice = (
                "Limit prolonged outdoor exertion. Mandate tightly-fitted N95/FFP2 respirators during transit. "
                "Active thermal inversion boundary layer trapping ground-level particulates."
            )
    else:
        advice = "Ambient concentrations align with acceptable clinical outdoor tolerance."

    return {
        "city": data["city"],
        "who_pm25_guideline_threshold": f"{WHO_PM25_LIMIT} µg/m³",
        "current_pm25": f"{curr_pm25} µg/m³",
        "who_exceedance_multiplier": f"{pm25_exceedance}x above WHO safety threshold",
        "exposure_risk_tier": risk_tier,
        "clinical_precaution": advice,
    }


@mcp.tool()
def compare_regional_zones() -> Dict[str, Any]:
    """
    Aggregates pollution telemetry across Indian geographic macro-zones 
    (North, South, East, West) to explain atmospheric dispersion differences.
    """
    analytics = AQIAnalytics()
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
    Returns the exact complete atmospheric telemetry record (PM2.5, PM10, CO, NO2, 
    SO2, O3, timestamps, coordinates, and provider AQI) for an Indian city from analytical storage.
    
    Args:
        city: City name.
    """
    with _get_ro_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT * FROM aqi_observations WHERE LOWER(city) = LOWER(?) ORDER BY timestamp_utc DESC LIMIT 1;",
            (city.strip(),),
        )
        row = cursor.fetchone()

    if not row:
        return {"error": f"No telemetry record found for city '{city}'"}

    return dict(row)


@mcp.tool()
def get_city_aqi_adaptive(city: str) -> Dict[str, Any]:
    """
    Read-Through Cache with On-Demand Dynamic Fallback: Checks local database first.
    If the city is absent from the active 8 metropolitan cities, executes an immediate
    7-day historical backfill from Open-Meteo, validates records through the quarantine engine,
    persists them to storage, and returns instant analytical metrics.
    
    Args:
        city: Any Indian city (e.g., 'Pune', 'Jaipur', 'Chandigarh', 'Patna').
    """
    clean_city = city.strip().title()

    # 1. Fast Cache Hit Path (2ms)
    with _get_ro_connection() as conn:
        row = conn.execute(
            "SELECT * FROM aqi_observations WHERE LOWER(city) = LOWER(?) ORDER BY timestamp_utc DESC LIMIT 1;",
            (clean_city,),
        ).fetchone()

    if row:
        res = dict(row)
        res["source"] = "local_cache_hit"
        return res

    # 2. Dynamic Fallback: City not monitored yet. Ingest on-demand!
    try:
        extractor = AQIExtractor()
        raw_records = extractor.fetch_city_dynamic(city=clean_city, past_days=7)
        if not raw_records:
            return {"error": f"Could not resolve geographic coordinates or live telemetry for '{city}'."}

        transformer = AQITransformer()
        clean_records, _ = transformer.transform_batch(raw_records)

        loader = AQILoader()
        loader.load_observations(clean_records)

        latest = clean_records[-1]
        return {
            "city": clean_city,
            "status": "Dynamically fetched and enrolled into national telemetry database",
            "records_ingested": len(clean_records),
            "latest_timestamp_ist": latest.timestamp_local,
            "pm2_5": latest.pm2_5,
            "pm10": latest.pm10,
            "cpcb_category": latest.aqi_category,
            "source": "on_demand_backfill",
        }
    except Exception as exc:
        return {"error": f"Dynamic extraction failed for '{city}': {str(exc)}"}


def main():
    """Entrypoint with dual-transport switch: stdio for local AI, SSE for cloud hosting."""
    is_cloud_deployment = bool(os.getenv("RENDER") or os.getenv("PORT") or os.getenv("RAILWAY_ENVIRONMENT"))

    if is_cloud_deployment:
        port = int(os.getenv("PORT", 8000))
        print(f"Starting IndiMeteo Remote MCP Server on 0.0.0.0:{port} via SSE...", file=sys.stderr)
        mcp.run(transport="sse", host="0.0.0.0", port=port)
    else:
        # Default local mode for Claude Desktop / Cursor
        mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
