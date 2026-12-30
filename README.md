# IndiMeteo — Remote MCP Server & Indian Air Quality Intelligence Engine

[![Model Context Protocol](https://img.shields.io/badge/MCP-Streamable%20HTTP%20%7C%20SSE%20%7C%20stdio-blueviolet)](https://modelcontextprotocol.io/)
[![Python](https://img.shields.io/badge/Python-3.9%2B-blue?logo=python&logoColor=white)](https://www.python.org/)
[![Database](https://img.shields.io/badge/Database-Neon%20PostgreSQL%20%7C%20SQLite-003B57?logo=postgresql&logoColor=white)](https://neon.tech/)
[![ML Anomaly](https://img.shields.io/badge/ML-Isolation%20Forest%20%7C%20Scikit--learn-F7931E?logo=scikit-learn&logoColor=white)](https://scikit-learn.org/)
[![Tests](https://img.shields.io/badge/pytest-58%20passing-success)](#testing)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

**IndiMeteo** is a production **Model Context Protocol (MCP) server** that connects AI agents (**Antigravity**, **Claude Desktop**, **Cursor**) to a truth-checked, database-backed Indian air quality intelligence and personal exposure engine.

* **Live Endpoint:** [https://indimeteo.onrender.com](https://indimeteo.onrender.com) · **Health:** [`/health`](https://indimeteo.onrender.com/health)
* **Transports:** Streamable HTTP (`/mcp`), legacy HTTP+SSE (`/sse`), and local `stdio`
* **Storage:** Dual backend — **Neon Serverless PostgreSQL** (via `DATABASE_URL`) or local **SQLite** (zero setup)

---

## Why IndiMeteo?

Generic weather MCP servers act as thin HTTP wrappers that dump raw JSON into the model's context window and report whichever single number comes back first.

In India, AQI apps frequently disagree by 30–100+ points due to **model vs. ground-station gaps**, **US EPA vs. CPCB scales**, and **faulty/fog-glitched sensors**. IndiMeteo adds the verification and engineering layer:

1. **Cached-DB Architecture:** Serves pre-validated observations from Neon PostgreSQL or SQLite instead of hammering upstream APIs on every prompt.
2. **2-Source Truth-Checking:** Compares **Open-Meteo** modeled feeds against real **WAQI / AQICN** ground stations and explains *why* numbers disagree (`SCALE_MISMATCH`, `SOURCES_AGREE`, `MODERATE_DIVERGENCE`, `LOCAL_SPIKE_OR_GRID_SMOOTHING`).
3. **Dual AQI Scales:** Computes estimated **Indian CPCB NAQI** from official pollutant breakpoints (`PM2.5`, `PM10`, `NO2`, `SO2`, `CO`, `O3`) alongside provider **US EPA AQI** — clearly distinguishing both scales.
4. **ML & Physics Sensor Audits:** Runs **Scikit-learn `IsolationForest`**, **optical inversion checks** (`PM2.5 > 1.05 × PM10`), and **flatline/stuck-sensor detection** across 6 pollutants.
5. **On-Demand Any-City Backfill:** Beyond the **8 default metros**, querying any Indian city via `get_city_aqi_adaptive` automatically geocodes it, runs a **7-day hourly backfill**, validates/quarantines records, and persists them.
6. **Personal Exposure & Planning:** Evaluates **WHO 2021** limits (`PM2.5` & `NO2`), scans upcoming hourly forecasts for the cleanest outdoor window, and tracks user profiles and exposure logs.

---

## Architecture

```mermaid
flowchart LR
    subgraph Clients["MCP Clients"]
        AGY["Antigravity / Cursor / Claude Desktop"]
    end

    subgraph Transport["Multi-Transport Layer"]
        MCP["Streamable HTTP (/mcp)"]
        SSE["Legacy SSE (/sse + /messages/)"]
        STDIO["Local stdio"]
    end

    subgraph Server["IndiMeteo Server (Render / Local)"]
        CORE["MCPServer (11 Tools)<br/>Optional Bearer Auth"]
        HEALTH["GET/HEAD /health · POST /refresh"]
        ML["Isolation Forest + Physics Audits"]
    end

    subgraph Data["Data & Storage Tier"]
        DB[("Neon PostgreSQL / SQLite")]
        OM["Open-Meteo Air Quality & Geocoding"]
        WAQI["WAQI / AQICN Ground Stations"]
    end

    AGY <== "JSON-RPC 2.0" ==> MCP & SSE & STDIO
    MCP & SSE & STDIO --> CORE
    CORE <--> DB & ML
    CORE -. "on-demand / forecast" .-> OM & WAQI
    HEALTH --> DB
    HEALTH -. "secret-gated hourly sync" .-> OM & WAQI
```

---

## Example Live Output

Calling `explain_aqi_discrepancy("Mumbai")` against the live Render + Neon deployment:

```json
{
  "city": "Mumbai",
  "confidence": "HIGH_SOURCES_AGREE",
  "aqi_percent_divergence": 0.6,
  "modeled_open_meteo": {
    "timestamp_ist": "2026-12-31T03:30:00+05:30",
    "pm2_5_ug_m3": 87.3,
    "us_epa_aqi": 164.0,
    "us_epa_category": "Unhealthy",
    "estimated_cpcb_naqi": 191,
    "estimated_cpcb_category": "Moderate"
  },
  "ground_station_waqi": {
    "station_name": "Kurla, Mumbai, India",
    "waqi_aqi_us_scale": 165.0
  },
  "divergence_reasons": [
    "SCALE_MISMATCH: Estimated CPCB NAQI (191) and US EPA AQI (164.0) differ by 27.0 points because India and the US use different breakpoints.",
    "SOURCES_AGREE: Ground station (165.0) and Open-Meteo model (164.0) align within 0.6%."
  ]
}
```

---

## Exposed MCP Tools (11)

### Telemetry & Truth-Checking
| Tool | Parameters | Description |
| :--- | :--- | :--- |
| `get_national_aqi_standing` | `city: str` | Latest reading with **both** estimated CPCB NAQI and US EPA AQI, pollutant breakdown, and ~24h `PM2.5` delta. |
| `explain_aqi_discrepancy` | `city: str` | Cross-checks Open-Meteo modeled data vs. WAQI ground stations and flags scale mismatches or divergence. |
| `get_city_aqi_adaptive` | `city: str` | Read-through cache: returns cached DB row or geocodes + runs an on-demand **7-day hourly backfill** for any Indian city. |
| `compare_regional_zones` | *(none)* | SQL aggregation comparing Indian macro-zones (North, South, East, West). |
| `get_raw_city_observation_payload` | `city: str` | Full stored 6-pollutant observation record with IST/UTC timestamps and coordinates. |

### Diagnostics & Clinical Health
| Tool | Parameters | Description |
| :--- | :--- | :--- |
| `audit_sensor_reliability` | `city: str` | `IsolationForest` outlier score, `PM2.5 > 1.05 × PM10` optical inversion check, and stuck-sensor flatline check. |
| `assess_who_health_exposure` | `city: str, vulnerable_cohort: bool = False, user_id: str = "default"` | Evaluates **WHO 2021** 24h limits (`PM2.5`: `15 µg/m³`, `NO2`: `25 µg/m³`) and any saved personal threshold. |

### Personal Planner & Exposure Tracking
| Tool | Parameters | Description |
| :--- | :--- | :--- |
| `find_best_outdoor_window` | `city: str, hours_ahead: int = 24, activity: str = "walking"` | Scans upcoming hourly Open-Meteo forecast to recommend the lowest-exposure outdoor window. |
| `set_user_profile` | `home_city, work_city="", sensitivity_group="general", pm25_alert_threshold=60.0, default_activity_minutes=30, user_id="default"` | Saves city, sensitivity group (`general`, `asthma`, `child`, `elderly`, `cardiovascular`), and alert threshold. |
| `log_outdoor_exposure` | `city: str, duration_minutes: int, activity: str = "walking", user_id: str = "default", notes: str = ""` | Logs an outdoor session joined with the latest verified `PM2.5`/`NO2` and WHO multiple. |
| `get_exposure_report` | `days: int = 7, user_id: str = "default"` | Summarizes total sessions, minutes outdoors, peak/average `PM2.5`, and threshold exceedances. |

---

## Quickstart

### Option 1: Run Locally (`stdio`) — Zero Accounts Required

Defaults to local **SQLite** (`aqi_india.db`). No cloud DB or API keys needed.

```bash
git clone https://github.com/HxWildE/-IndiMeteo-MCP-SERVER.git
cd -IndiMeteo-MCP-SERVER
pip install -r requirements.txt

# Fetch fresh live data for the 8 default Indian metros
python -m aqi_pipeline.pipeline --mode live --show-recent
```

Add to your MCP client config (**Claude Desktop**, **Cursor**, or **Antigravity**):

```json
{
  "mcpServers": {
    "indimeteo": {
      "command": "python",
      "args": ["/absolute/path/to/-IndiMeteo-MCP-SERVER/server.py"]
    }
  }
}
```

### Option 2: Connect to a Remote Hosted Server

For **Antigravity** and modern clients (Streamable HTTP `/mcp`):

```json
{
  "mcpServers": {
    "IndiMeteo": {
      "url": "https://indimeteo.onrender.com/mcp",
      "headers": {
        "Authorization": "Bearer <MCP_AUTH_TOKEN>"
      }
    }
  }
}
```

*(For legacy SSE-only clients, use `/sse` instead of `/mcp`. The live instance currently requires a Bearer token.)*

### Option 3: Self-Host Your Own Fork (Render + Neon)

1. Fork this repo and create a free PostgreSQL database on [Neon](https://neon.tech/).
2. Deploy as a Python Web Service on [Render](https://render.com/):
   * **Build Command:** `pip install -r requirements.txt`
   * **Start Command:** `python server.py`
3. Set environment variables (see below). Tables are auto-created on first run.
4. *(Optional)* Keep Render warm by pinging `GET/HEAD /health` every 10 minutes (e.g., UptimeRobot), and trigger hourly ingestion via `POST /refresh` with header `X-Refresh-Secret: <REFRESH_SECRET>` (e.g., `cron-job.org`).

---

## Environment Variables

Copy `.env.example` to `.env` (or `.env.local`) for local customization. Both are loaded automatically (`override=False`).

| Variable | Required | Purpose |
| :--- | :--- | :--- |
| `DATABASE_URL` | No | Neon/PostgreSQL connection string. Leave blank to use local SQLite. |
| `WAQI_API_TOKEN` | No | Free token from [AQICN](https://aqicn.org/data-platform/token/) to enable ground-station cross-checking in `explain_aqi_discrepancy`. |
| `MCP_AUTH_TOKEN` | No | When set, protects `/mcp`, `/sse`, and `/messages/` with `Authorization: Bearer <token>` while keeping `/` and `/health` public. |
| `REFRESH_SECRET` | No | Secret required in `X-Refresh-Secret` (or Bearer header) for `POST /refresh`. Returns `503` if unset. |
| `RENDER` / `PORT` | Cloud | Switches `server.py` from local `stdio` mode to cloud HTTP mode (`/mcp` + `/sse`). |
| `AQI_EXECUTION_MODE` | No | `live` or `fixture` (default in `.env.example`: `fixture`). |

---

## HTTP Endpoints (Cloud Mode)

| Method & Path | Auth | Description |
| :--- | :--- | :--- |
| `GET / HEAD /` | Public | Service metadata and endpoint directory. |
| `GET / HEAD /health` | Public | DB connectivity, backend type (`postgres`/`sqlite`), row count, latest observation timestamp, and feature flags. |
| `POST /refresh` | `REFRESH_SECRET` | Runs a live ETL pull across the 8 default metros + optional WAQI ground-station updates. |
| `POST / GET /mcp` | Optional Bearer | Modern MCP **Streamable HTTP** endpoint (stateless JSON mode). |
| `GET /sse` & `/messages/` | Optional Bearer | Legacy MCP **HTTP+SSE** endpoints for backward compatibility. |

---

## Testing

```bash
# Run offline unit & integration tests (58 tests; automatically isolated from cloud DATABASE_URL)
python -m pytest -m "not live" -q

# Optional bounded live smoke test against Open-Meteo
python -m pytest --run-live
```

---

## Security & Data Honesty Notes

* **Read-only MCP reads:** SQLite uses native `?mode=ro` URI enforcement; PostgreSQL uses read-only transactions (`conn.set_session(readonly=True)`). Only explicit, parameterized profile/exposure/cache-backfill tools perform writes.
* **Stdio-safe logging:** All pipeline logs emit to `stderr` so JSON-RPC frames on `stdout` are never corrupted.
* **Transparent limitations:**
  * Estimated **CPCB NAQI** is computed from hourly pollutant readings (labeled as `instantaneous_estimate_from_hourly_concentrations`), not a 24-hour rolling regulatory average.
  * **WAQI** `iaqi` fields are sub-indices (US EPA scale), not raw `µg/m³` concentrations — labeled explicitly in responses.
  * `POST /refresh` refreshes the **8 default metros**; cities enrolled on demand via `get_city_aqi_adaptive` stay cached until queried again.

---

## License

Distributed under the **MIT License** — see [LICENSE](LICENSE).
