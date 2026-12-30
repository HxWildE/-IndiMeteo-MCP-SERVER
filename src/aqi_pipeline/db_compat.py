"""
Dual-Backend Database Compatibility Layer (SQLite + PostgreSQL / Neon).

Allows IndiMeteo to run with zero setup locally on SQLite while seamlessly
switching to Neon Serverless PostgreSQL whenever DATABASE_URL is configured.
"""

from __future__ import annotations
import os
import sqlite3
from contextlib import contextmanager
from typing import Any, Dict, Generator, List, Optional, Sequence, Tuple


def is_postgres_url(url: Optional[str]) -> bool:
    """Returns True when the connection URL targets PostgreSQL."""
    if not url:
        return False
    lower = url.strip().lower()
    return lower.startswith("postgres://") or lower.startswith("postgresql://")


def normalize_postgres_url(url: str) -> str:
    """Normalizes legacy 'postgres://' URLs to 'postgresql://' for psycopg2."""
    clean = url.strip()
    if clean.startswith("postgres://"):
        return "postgresql://" + clean[len("postgres://") :]
    return clean


def get_backend(database_url: Optional[str] = None) -> str:
    """Returns 'postgres' if DATABASE_URL points to Postgres, else 'sqlite'."""
    url = database_url if database_url is not None else os.getenv("DATABASE_URL")
    return "postgres" if is_postgres_url(url) else "sqlite"


def adapt_query(sql: str, backend: str) -> str:
    """Adapts '?' parameter placeholders to '%s' for psycopg2."""
    if backend == "postgres":
        return sql.replace("?", "%s")
    return sql


def _import_psycopg2():
    """Lazy import psycopg2 so local SQLite installs work without it."""
    try:
        import psycopg2
        import psycopg2.extras

        return psycopg2, psycopg2.extras
    except ImportError as exc:
        raise RuntimeError(
            "DATABASE_URL points to PostgreSQL, but psycopg2 is not installed. "
            "Run: pip install psycopg2-binary"
        ) from exc


@contextmanager
def open_postgres_connection(
    database_url: str, readonly: bool = False
) -> Generator[Any, None, None]:
    """Opens a managed PostgreSQL connection (optionally strictly read-only)."""
    psycopg2, psycopg2_extras = _import_psycopg2()
    conn = psycopg2.connect(
        normalize_postgres_url(database_url),
        cursor_factory=psycopg2_extras.RealDictCursor,
    )
    if readonly:
        conn.set_session(readonly=True, autocommit=True)
    try:
        yield conn
    finally:
        conn.close()


@contextmanager
def open_sqlite_connection(
    db_path: str, readonly: bool = False
) -> Generator[sqlite3.Connection, None, None]:
    """Opens a managed SQLite connection (optionally strictly read-only via URI)."""
    abs_path = os.path.abspath(db_path)
    if readonly:
        conn = sqlite3.connect(f"file:{abs_path}?mode=ro", uri=True)
    else:
        conn = sqlite3.connect(abs_path)
        conn.execute("PRAGMA foreign_keys = ON;")
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()


def fetch_all_dicts(
    sql: str,
    params: Sequence[Any] = (),
    *,
    db_path: Optional[str] = None,
    database_url: Optional[str] = None,
    readonly: bool = True,
) -> List[Dict[str, Any]]:
    """Executes a SELECT query on SQLite or PostgreSQL and returns a list of dicts."""
    url = database_url if database_url is not None else os.getenv("DATABASE_URL")
    backend = get_backend(url)
    query = adapt_query(sql, backend)

    if backend == "postgres":
        assert url is not None
        with open_postgres_connection(url, readonly=readonly) as conn:
            with conn.cursor() as cur:
                cur.execute(query, tuple(params))
                rows = cur.fetchall()
                return [dict(r) for r in rows]

    path = db_path or os.getenv("AQI_DB_PATH") or "aqi_india.db"
    with open_sqlite_connection(path, readonly=readonly) as conn:
        rows = conn.execute(query, tuple(params)).fetchall()
        return [dict(r) for r in rows]


def fetch_one_dict(
    sql: str,
    params: Sequence[Any] = (),
    *,
    db_path: Optional[str] = None,
    database_url: Optional[str] = None,
    readonly: bool = True,
) -> Optional[Dict[str, Any]]:
    """Executes a SELECT query returning the first row as a dict, or None."""
    rows = fetch_all_dicts(
        sql,
        params,
        db_path=db_path,
        database_url=database_url,
        readonly=readonly,
    )
    return rows[0] if rows else None


SQLITE_EXTRA_DDL = """
-- Ground monitoring station readings (e.g., WAQI / CPCB-aggregated feeds) for truth-checking
CREATE TABLE IF NOT EXISTS ground_station_observations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    city TEXT NOT NULL,
    source_name TEXT NOT NULL,
    station_name TEXT,
    timestamp_utc TEXT NOT NULL,
    pm2_5 REAL,
    pm10 REAL,
    carbon_monoxide REAL,
    nitrogen_dioxide REAL,
    sulphur_dioxide REAL,
    ozone REAL,
    provider_aqi REAL,
    raw_url TEXT,
    fetched_at_utc TEXT NOT NULL,
    CONSTRAINT uq_ground_city_source_ts UNIQUE (city, source_name, timestamp_utc)
);

CREATE INDEX IF NOT EXISTS idx_ground_city_ts ON ground_station_observations (city, timestamp_utc);

-- Personalization: user health sensitivity & threshold profiles
CREATE TABLE IF NOT EXISTS user_profiles (
    user_id TEXT PRIMARY KEY,
    home_city TEXT NOT NULL,
    work_city TEXT,
    sensitivity_group TEXT NOT NULL DEFAULT 'general',
    pm25_alert_threshold REAL NOT NULL DEFAULT 60.0,
    default_activity_minutes INTEGER NOT NULL DEFAULT 30,
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Personalization: outdoor activity exposure logs
CREATE TABLE IF NOT EXISTS exposure_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id TEXT NOT NULL DEFAULT 'default',
    city TEXT NOT NULL,
    activity_type TEXT NOT NULL,
    started_at_utc TEXT NOT NULL,
    duration_mins INTEGER NOT NULL,
    avg_pm25 REAL,
    avg_no2 REAL,
    who_multiple REAL,
    notes TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_exposure_user_ts ON exposure_logs (user_id, started_at_utc);
"""

POSTGRES_SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS aqi_observations (
    id BIGSERIAL PRIMARY KEY,
    city TEXT NOT NULL,
    state TEXT,
    zone TEXT,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    timestamp_local TEXT NOT NULL,
    timestamp_utc TEXT NOT NULL,
    pm2_5 DOUBLE PRECISION,
    pm10 DOUBLE PRECISION,
    carbon_monoxide DOUBLE PRECISION,
    nitrogen_dioxide DOUBLE PRECISION,
    sulphur_dioxide DOUBLE PRECISION,
    ozone DOUBLE PRECISION,
    provider_aqi DOUBLE PRECISION,
    aqi_category TEXT NOT NULL,
    data_source TEXT NOT NULL,
    extracted_at_utc TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_city_timestamp UNIQUE (city, timestamp_utc)
);

CREATE INDEX IF NOT EXISTS idx_aqi_city_timestamp ON aqi_observations (city, timestamp_utc);
CREATE INDEX IF NOT EXISTS idx_aqi_category ON aqi_observations (aqi_category);
CREATE INDEX IF NOT EXISTS idx_aqi_timestamp_utc ON aqi_observations (timestamp_utc);

CREATE TABLE IF NOT EXISTS aqi_quarantine (
    id BIGSERIAL PRIMARY KEY,
    city TEXT NOT NULL,
    timestamp_local TEXT,
    rejection_reason TEXT NOT NULL,
    raw_payload_snippet TEXT,
    quarantined_at_utc TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id TEXT PRIMARY KEY,
    execution_mode TEXT NOT NULL,
    status TEXT NOT NULL,
    records_extracted INTEGER NOT NULL DEFAULT 0,
    records_accepted INTEGER NOT NULL DEFAULT 0,
    records_quarantined INTEGER NOT NULL DEFAULT 0,
    records_inserted INTEGER NOT NULL DEFAULT 0,
    records_updated INTEGER NOT NULL DEFAULT 0,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    elapsed_seconds DOUBLE PRECISION,
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS ground_station_observations (
    id BIGSERIAL PRIMARY KEY,
    city TEXT NOT NULL,
    source_name TEXT NOT NULL,
    station_name TEXT,
    timestamp_utc TEXT NOT NULL,
    pm2_5 DOUBLE PRECISION,
    pm10 DOUBLE PRECISION,
    carbon_monoxide DOUBLE PRECISION,
    nitrogen_dioxide DOUBLE PRECISION,
    sulphur_dioxide DOUBLE PRECISION,
    ozone DOUBLE PRECISION,
    provider_aqi DOUBLE PRECISION,
    raw_url TEXT,
    fetched_at_utc TEXT NOT NULL,
    CONSTRAINT uq_ground_city_source_ts UNIQUE (city, source_name, timestamp_utc)
);

CREATE INDEX IF NOT EXISTS idx_ground_city_ts ON ground_station_observations (city, timestamp_utc);

CREATE TABLE IF NOT EXISTS user_profiles (
    user_id TEXT PRIMARY KEY,
    home_city TEXT NOT NULL,
    work_city TEXT,
    sensitivity_group TEXT NOT NULL DEFAULT 'general',
    pm25_alert_threshold DOUBLE PRECISION NOT NULL DEFAULT 60.0,
    default_activity_minutes INTEGER NOT NULL DEFAULT 30,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS exposure_logs (
    id BIGSERIAL PRIMARY KEY,
    user_id TEXT NOT NULL DEFAULT 'default',
    city TEXT NOT NULL,
    activity_type TEXT NOT NULL,
    started_at_utc TEXT NOT NULL,
    duration_mins INTEGER NOT NULL,
    avg_pm25 DOUBLE PRECISION,
    avg_no2 DOUBLE PRECISION,
    who_multiple DOUBLE PRECISION,
    notes TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_exposure_user_ts ON exposure_logs (user_id, started_at_utc);
"""
