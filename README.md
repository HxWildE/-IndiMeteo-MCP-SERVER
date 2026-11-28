# IndiMeteo: National Air Quality Intelligence & Sensor Diagnostic MCP Server

[![Model Context Protocol](https://img.shields.io/badge/MCP-2.0%20Standard-blueviolet?logo=anthropic&logoColor=white)](https://modelcontextprotocol.io/)
[![Python](https://img.shields.io/badge/Python-3.9%20%7C%203.10%20%7C%203.11%20%7C%203.12%20%7C%203.14-blue?logo=python&logoColor=white)](https://www.python.org/)
[![Database](https://img.shields.io/badge/Database-SQLite%20%7C%20Neon%20Postgres-003B57?logo=postgresql&logoColor=white)](https://neon.tech/)
[![ML Anomaly](https://img.shields.io/badge/ML-Isolation%20Forest%20%7C%20Scikit--Learn-F7931E?logo=scikit-learn&logoColor=white)](https://scikit-learn.org/)
[![Transport](https://img.shields.io/badge/Transport-stdio%20%7C%20HTTP%20SSE-success)](https://modelcontextprotocol.io/)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

An open-standard **Model Context Protocol (MCP) server** that connects frontier AI models (Anthropic Claude Desktop, Cursor IDE, Gemini, ChatGPT) to a resilient, quarantined, and statistically validated Indian environmental intelligence and sensor diagnostics platform.

---

## 1. Why IndiMeteo?

Generic weather MCP servers act as simple, dumb HTTP forwarders—they take an AI prompt, execute a slow outbound call, receive 5,000 tokens of raw nested JSON arrays, and dump them into the model's context window.

**IndiMeteo** is fundamentally different:
1. **Sub-millisecond Retrieval (Cached-DB Pattern)**: Reads pre-computed, timezone-normalized observations from local SQLite or Neon Serverless PostgreSQL in **under 2 milliseconds**, completely insulating users from upstream API rate limits (`HTTP 429`).
2. **Atmospheric Physics Validation**: Automatically detects **Optical Sensor Baseline Inversions** ($PM_{2.5} > 1.05 \cdot PM_{10}$) caused by fog, high humidity, or laser refraction, preventing AI models from hallucinating false health panics.
3. **Machine Learning Anomaly Auditing**: Runs an unsupervised **Scikit-learn `IsolationForest`** model across 6 standardized pollutant dimensions (`PM2.5`, `PM10`, `CO`, `NO2`, `SO2`, `O3`) with explainable top-contributor attribution.
4. **CPCB NAQI & WHO 2021 Guidance**: Evaluates telemetry against the official Indian Central Pollution Control Board (CPCB) categories (`Good` to `Severe`) and WHO clinical thresholds, generating tailored precautions for vulnerable cohorts (children, asthmatics, elderly).
5. **Read-Through Cache with On-Demand Fallback**: If an AI queries an unmonitored Indian city (e.g. Pune, Jaipur, Chandigarh), the server dynamically executes an immediate 7-day historical backfill, validates records, updates storage, and returns analytical metrics.

---

## 2. System Architecture

```mermaid
flowchart LR
    subgraph Host["MCP Client Host (Any AI Assistant)"]
        CLAUDE["Claude Desktop / Cursor / Gemini"]
    end

    subgraph Transport["Dual Transport Layer"]
        STDIO["Local: stdio (Terminal Pipe)"]
        SSE["Remote: Server-Sent Events (HTTPS / Port 443)"]
    end

    subgraph Server["IndiMeteo MCP Server Engine"]
        FAST["FastMCP / ASGI Server"]
        T1["get_national_aqi_standing()"]
        T2["audit_sensor_reliability()"]
        T3["assess_who_health_exposure()"]
        T4["compare_regional_zones()"]
        T5["get_raw_city_observation_payload()"]
        T6["get_city_aqi_adaptive()"]
        FAST --> T1 & T2 & T3 & T4 & T5 & T6
    end

    subgraph Storage["Analytical Storage Tier"]
        DB[("SQLite aqi_india.db / Neon Cloud PostgreSQL")]
        ML["Scikit-learn Isolation Forest Engine"]
        EXTRACT["Dynamic Open-Meteo Ingestion Fallback"]
    end

    CLAUDE <== "JSON-RPC 2.0" ==> STDIO & SSE
    STDIO & SSE --> FAST
    FAST <--> DB & ML
    T6 -.-> EXTRACT -.-> DB
```

---

## 3. The 6 Exposed Tools

| Tool Name | Parameters | Description |
| :--- | :--- | :--- |
| `get_national_aqi_standing` | `city: str` | Returns CPCB NAQI category (`Good` to `Severe`), 24h peak delta percentage, and core pollutant concentrations. |
| `audit_sensor_reliability` | `city: str` | Runs Isolation Forest outlier detection and checks optical inversion rules ($PM_{2.5} > 1.05 \cdot PM_{10}$) to determine sensor trustworthiness. |
| `assess_who_health_exposure` | `city: str, vulnerable_cohort: bool` | Computes WHO 2021 safety threshold exceedance multiplier ($PM_{2.5} > 15\,\mu\text{g/m}^3$) and delivers medical precautions for asthmatics/children. |
| `compare_regional_zones` | *(None)* | SQL aggregation comparing geographic macro-zones (Indo-Gangetic North inversion trap vs Peninsular South coastal dispersion). |
| `get_raw_city_observation_payload` | `city: str` | Returns the complete 6-pollutant raw dictionary record with IST/UTC timestamps and coordinates. |
| `get_city_aqi_adaptive` | `city: str` | Checks local DB (2ms); if absent, dynamically executes an on-demand 7-day historical backfill and enrolls the new city. |

---

## 4. Quickstart: Connect to Your Favorite AI

### 1. Claude Desktop (Anthropic)
Edit your `claude_desktop_config.json`:
* **Windows**: `%APPDATA%\Claude\claude_desktop_config.json`
* **Mac**: `~/Library/Application Support/Claude/claude_desktop_config.json`

```json
{
  "mcpServers": {
    "indimeteo": {
      "command": "python",
      "args": ["C:\\path\\to\\IndiMeteo MCP SERVER\\server.py"]
    }
  }
}
```

### 2. Cursor IDE
In Cursor IDE, open **Settings** $\to$ **Features** $\to$ **MCP Servers** $\to$ Click **"Add New MCP Server"**:
* **Name**: `indimeteo`
* **Type**: `command`
* **Command**: `python server.py`

Or for remote cloud SSE connection:
* **Name**: `indimeteo`
* **Type**: `sse`
* **URL**: `https://your-indimeteo-app.onrender.com/sse`

---

## 5. Running & Testing

```bash
# Install dependencies
pip install -r requirements.txt

# Run automated tests
python -m pytest tests/test_mcp_server.py -v

# Run local stdio server
python server.py

# Run remote SSE server
PORT=8000 python server.py
```

---

## 6. Private Context & Cloud Deployment Guide

For full step-by-step instructions on setting up **Neon Serverless PostgreSQL (90s)**, deploying to **Render.com**, and configuring **UptimeRobot 24/7 Zero Cold Start**, read:
📄 `private_docs/INDIMETEO_MCP_MASTER_CONTEXT_AND_SETUP_GUIDE.md` *(kept strictly local via `.gitignore`)*.

---

## 7. License

Distributed under the MIT License. See `LICENSE` for more information.
