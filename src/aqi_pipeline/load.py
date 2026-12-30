"""
Load Stage for AQI India ETL Pipeline.

Manages persistent relational storage in SQLite with:
- Automatic schema creation, constraints, and indexes
- Strict idempotency via natural composite unique key (city, timestamp_utc)
- Accurate accounting of inserted vs. updated records
- Transactional atomicity: partial failures rollback to prevent corrupted state
- Quarantine logging for data quality governance
- Pipeline run metadata audit tracking
- Inspection utilities for CLI diagnostics and integration tests
"""

from __future__ import annotations
import logging
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Generator, List, Optional, Tuple

from aqi_pipeline.config import PipelineConfig
from aqi_pipeline.db_compat import (
    POSTGRES_SCHEMA_DDL,
    SQLITE_EXTRA_DDL,
    adapt_query,
    get_backend,
    open_postgres_connection,
    open_sqlite_connection,
)
from aqi_pipeline.logging_config import setup_logger
from aqi_pipeline.transform import ObservationRecord, QuarantineRecord


SCHEMA_DDL = """
-- Analytical table for clean, validated air quality measurements
CREATE TABLE IF NOT EXISTS aqi_observations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    city TEXT NOT NULL,
    state TEXT,
    zone TEXT,
    latitude REAL NOT NULL,
    longitude REAL NOT NULL,
    timestamp_local TEXT NOT NULL,
    timestamp_utc TEXT NOT NULL,
    pm2_5 REAL,
    pm10 REAL,
    carbon_monoxide REAL,
    nitrogen_dioxide REAL,
    sulphur_dioxide REAL,
    ozone REAL,
    provider_aqi REAL,
    aqi_category TEXT NOT NULL,
    data_source TEXT NOT NULL,
    extracted_at_utc TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    CONSTRAINT uq_city_timestamp UNIQUE (city, timestamp_utc)
);

-- Index for temporal and geographic query filtering
CREATE INDEX IF NOT EXISTS idx_aqi_city_timestamp ON aqi_observations (city, timestamp_utc);
CREATE INDEX IF NOT EXISTS idx_aqi_category ON aqi_observations (aqi_category);
CREATE INDEX IF NOT EXISTS idx_aqi_timestamp_utc ON aqi_observations (timestamp_utc);

-- Quarantine table for defective or out-of-range observations
CREATE TABLE IF NOT EXISTS aqi_quarantine (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    city TEXT NOT NULL,
    timestamp_local TEXT,
    rejection_reason TEXT NOT NULL,
    raw_payload_snippet TEXT,
    quarantined_at_utc TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Audit table tracking pipeline execution runs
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
    elapsed_seconds REAL,
    error_message TEXT
);
"""


class AQILoader:
    """Manages SQLite or PostgreSQL (Neon) storage, idempotency, and audit trails."""

    def __init__(self, config: PipelineConfig, logger: Optional[logging.Logger] = None) -> None:
        self.config = config
        self.logger = logger or setup_logger("aqi_pipeline.load")
        self.db_path = self.config.db_path
        self.database_url = self.config.database_url
        self.backend = get_backend(self.database_url)
        if self.backend == "sqlite":
            self._ensure_database_dir()
        self.init_schema()

    def _ensure_database_dir(self) -> None:
        """Creates parent directory for SQLite file if needed."""
        self.db_path.parent.mkdir(parents=True, exist_ok=True)

    @contextmanager
    def get_connection(self) -> Generator[Any, None, None]:
        """Provides a managed SQLite or PostgreSQL connection context."""
        if self.backend == "postgres":
            assert self.database_url is not None
            with open_postgres_connection(self.database_url, readonly=False) as conn:
                yield conn
            return

        with open_sqlite_connection(str(self.db_path), readonly=False) as conn:
            yield conn

    def init_schema(self) -> None:
        """Executes DDL statements to ensure all tables and indexes exist."""
        if self.backend == "postgres":
            with self.get_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(POSTGRES_SCHEMA_DDL)
                conn.commit()
            self.logger.debug("PostgreSQL database schema initialized")
            return

        with self.get_connection() as conn:
            conn.executescript(SCHEMA_DDL)
            conn.executescript(SQLITE_EXTRA_DDL)
            conn.commit()
        self.logger.debug(f"SQLite database schema initialized at {self.db_path}")

    def load_observations(
        self, records: List[ObservationRecord]
    ) -> Tuple[int, int]:
        """
        Idempotently loads cleaned observations into `aqi_observations`.

        Returns:
            Tuple of (records_inserted, records_updated)
        """
        if not records:
            return 0, 0

        inserted_count = 0
        updated_count = 0

        if self.backend == "postgres":
            pg_upsert = """
            INSERT INTO aqi_observations (
                city, state, zone, latitude, longitude,
                timestamp_local, timestamp_utc,
                pm2_5, pm10, carbon_monoxide, nitrogen_dioxide, sulphur_dioxide, ozone,
                provider_aqi, aqi_category, data_source, extracted_at_utc,
                created_at, updated_at
            ) VALUES (
                %(city)s, %(state)s, %(zone)s, %(latitude)s, %(longitude)s,
                %(timestamp_local)s, %(timestamp_utc)s,
                %(pm2_5)s, %(pm10)s, %(carbon_monoxide)s, %(nitrogen_dioxide)s, %(sulphur_dioxide)s, %(ozone)s,
                %(provider_aqi)s, %(aqi_category)s, %(data_source)s, %(extracted_at_utc)s,
                NOW(), NOW()
            )
            ON CONFLICT (city, timestamp_utc) DO UPDATE SET
                state = EXCLUDED.state,
                zone = EXCLUDED.zone,
                latitude = EXCLUDED.latitude,
                longitude = EXCLUDED.longitude,
                timestamp_local = EXCLUDED.timestamp_local,
                pm2_5 = EXCLUDED.pm2_5,
                pm10 = EXCLUDED.pm10,
                carbon_monoxide = EXCLUDED.carbon_monoxide,
                nitrogen_dioxide = EXCLUDED.nitrogen_dioxide,
                sulphur_dioxide = EXCLUDED.sulphur_dioxide,
                ozone = EXCLUDED.ozone,
                provider_aqi = EXCLUDED.provider_aqi,
                aqi_category = EXCLUDED.aqi_category,
                data_source = EXCLUDED.data_source,
                extracted_at_utc = EXCLUDED.extracted_at_utc,
                updated_at = NOW();
            """
            with self.get_connection() as conn:
                try:
                    with conn.cursor() as cur:
                        for rec in records:
                            cur.execute(
                                "SELECT 1 FROM aqi_observations WHERE city = %s AND timestamp_utc = %s",
                                (rec.city, rec.timestamp_utc),
                            )
                            exists = cur.fetchone() is not None
                            cur.execute(pg_upsert, rec.to_dict())
                            if exists:
                                updated_count += 1
                            else:
                                inserted_count += 1
                    conn.commit()
                    self.logger.info(
                        f"Loaded observations (postgres): {inserted_count} inserted, {updated_count} updated"
                    )
                except Exception as exc:
                    conn.rollback()
                    self.logger.error(f"Transaction aborted during observation load: {exc}")
                    raise
            return inserted_count, updated_count

        upsert_sql = """
        INSERT INTO aqi_observations (
            city, state, zone, latitude, longitude,
            timestamp_local, timestamp_utc,
            pm2_5, pm10, carbon_monoxide, nitrogen_dioxide, sulphur_dioxide, ozone,
            provider_aqi, aqi_category, data_source, extracted_at_utc,
            created_at, updated_at
        ) VALUES (
            :city, :state, :zone, :latitude, :longitude,
            :timestamp_local, :timestamp_utc,
            :pm2_5, :pm10, :carbon_monoxide, :nitrogen_dioxide, :sulphur_dioxide, :ozone,
            :provider_aqi, :aqi_category, :data_source, :extracted_at_utc,
            datetime('now'), datetime('now')
        )
        ON CONFLICT(city, timestamp_utc) DO UPDATE SET
            state = excluded.state,
            zone = excluded.zone,
            latitude = excluded.latitude,
            longitude = excluded.longitude,
            timestamp_local = excluded.timestamp_local,
            pm2_5 = excluded.pm2_5,
            pm10 = excluded.pm10,
            carbon_monoxide = excluded.carbon_monoxide,
            nitrogen_dioxide = excluded.nitrogen_dioxide,
            sulphur_dioxide = excluded.sulphur_dioxide,
            ozone = excluded.ozone,
            provider_aqi = excluded.provider_aqi,
            aqi_category = excluded.aqi_category,
            data_source = excluded.data_source,
            extracted_at_utc = excluded.extracted_at_utc,
            updated_at = datetime('now');
        """

        with self.get_connection() as conn:
            try:
                conn.execute("BEGIN TRANSACTION;")
                for rec in records:
                    # Check existence prior to upsert for accurate insert vs update metrics
                    cursor = conn.execute(
                        "SELECT 1 FROM aqi_observations WHERE city = ? AND timestamp_utc = ?",
                        (rec.city, rec.timestamp_utc),
                    )
                    exists = cursor.fetchone() is not None

                    conn.execute(upsert_sql, rec.to_dict())

                    if exists:
                        updated_count += 1
                    else:
                        inserted_count += 1

                conn.commit()
                self.logger.info(
                    f"Loaded observations: {inserted_count} inserted, {updated_count} updated"
                )
            except Exception as exc:
                conn.rollback()
                self.logger.error(f"Transaction aborted during observation load: {exc}")
                raise

        return inserted_count, updated_count

    def load_quarantine(self, records: List[QuarantineRecord]) -> int:
        """
        Inserts rejected observations into `aqi_quarantine`.
        """
        if not records:
            return 0

        if self.backend == "postgres":
            pg_sql = """
            INSERT INTO aqi_quarantine (
                city, timestamp_local, rejection_reason, raw_payload_snippet, quarantined_at_utc
            ) VALUES (
                %(city)s, %(timestamp_local)s, %(rejection_reason)s, %(raw_payload_snippet)s, %(quarantined_at_utc)s
            );
            """
            with self.get_connection() as conn:
                try:
                    with conn.cursor() as cur:
                        for rec in records:
                            cur.execute(pg_sql, rec.to_dict())
                    conn.commit()
                    self.logger.info(f"Recorded {len(records)} quarantined entries")
                    return len(records)
                except Exception as exc:
                    conn.rollback()
                    self.logger.error(f"Failed to record quarantine records: {exc}")
                    raise

        insert_sql = """
        INSERT INTO aqi_quarantine (
            city, timestamp_local, rejection_reason, raw_payload_snippet, quarantined_at_utc
        ) VALUES (
            :city, :timestamp_local, :rejection_reason, :raw_payload_snippet, :quarantined_at_utc
        );
        """

        with self.get_connection() as conn:
            try:
                conn.execute("BEGIN TRANSACTION;")
                for rec in records:
                    conn.execute(insert_sql, rec.to_dict())
                conn.commit()
                self.logger.info(f"Recorded {len(records)} quarantined entries")
                return len(records)
            except Exception as exc:
                conn.rollback()
                self.logger.error(f"Failed to record quarantine records: {exc}")
                raise

    def load_ground_station_observation(self, obs: Dict[str, Any]) -> None:
        """Upserts a single ground monitoring station reading for cross-source verification."""
        if self.backend == "postgres":
            sql = """
            INSERT INTO ground_station_observations (
                city, source_name, station_name, timestamp_utc,
                pm2_5, pm10, carbon_monoxide, nitrogen_dioxide, sulphur_dioxide, ozone,
                provider_aqi, raw_url, fetched_at_utc
            ) VALUES (
                %(city)s, %(source_name)s, %(station_name)s, %(timestamp_utc)s,
                %(pm2_5)s, %(pm10)s, %(carbon_monoxide)s, %(nitrogen_dioxide)s, %(sulphur_dioxide)s, %(ozone)s,
                %(provider_aqi)s, %(raw_url)s, %(fetched_at_utc)s
            )
            ON CONFLICT (city, source_name, timestamp_utc) DO UPDATE SET
                station_name = EXCLUDED.station_name,
                pm2_5 = EXCLUDED.pm2_5,
                pm10 = EXCLUDED.pm10,
                carbon_monoxide = EXCLUDED.carbon_monoxide,
                nitrogen_dioxide = EXCLUDED.nitrogen_dioxide,
                sulphur_dioxide = EXCLUDED.sulphur_dioxide,
                ozone = EXCLUDED.ozone,
                provider_aqi = EXCLUDED.provider_aqi,
                raw_url = EXCLUDED.raw_url,
                fetched_at_utc = EXCLUDED.fetched_at_utc;
            """
            with self.get_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(sql, obs)
                conn.commit()
            return

        sql = """
        INSERT INTO ground_station_observations (
            city, source_name, station_name, timestamp_utc,
            pm2_5, pm10, carbon_monoxide, nitrogen_dioxide, sulphur_dioxide, ozone,
            provider_aqi, raw_url, fetched_at_utc
        ) VALUES (
            :city, :source_name, :station_name, :timestamp_utc,
            :pm2_5, :pm10, :carbon_monoxide, :nitrogen_dioxide, :sulphur_dioxide, :ozone,
            :provider_aqi, :raw_url, :fetched_at_utc
        )
        ON CONFLICT(city, source_name, timestamp_utc) DO UPDATE SET
            station_name = excluded.station_name,
            pm2_5 = excluded.pm2_5,
            pm10 = excluded.pm10,
            carbon_monoxide = excluded.carbon_monoxide,
            nitrogen_dioxide = excluded.nitrogen_dioxide,
            sulphur_dioxide = excluded.sulphur_dioxide,
            ozone = excluded.ozone,
            provider_aqi = excluded.provider_aqi,
            raw_url = excluded.raw_url,
            fetched_at_utc = excluded.fetched_at_utc;
        """
        with self.get_connection() as conn:
            conn.execute(sql, obs)
            conn.commit()

    def upsert_user_profile(
        self,
        user_id: str,
        home_city: str,
        work_city: Optional[str],
        sensitivity_group: str,
        pm25_alert_threshold: float,
        default_activity_minutes: int,
    ) -> Dict[str, Any]:
        """Creates or updates a personalized user exposure profile."""
        now_expr = "NOW()" if self.backend == "postgres" else "datetime('now')"
        sql = adapt_query(
            f"""
            INSERT INTO user_profiles (
                user_id, home_city, work_city, sensitivity_group,
                pm25_alert_threshold, default_activity_minutes, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, {now_expr})
            ON CONFLICT(user_id) DO UPDATE SET
                home_city = excluded.home_city,
                work_city = excluded.work_city,
                sensitivity_group = excluded.sensitivity_group,
                pm25_alert_threshold = excluded.pm25_alert_threshold,
                default_activity_minutes = excluded.default_activity_minutes,
                updated_at = {now_expr};
            """,
            self.backend,
        )
        params = (
            user_id,
            home_city,
            work_city,
            sensitivity_group,
            pm25_alert_threshold,
            default_activity_minutes,
        )
        with self.get_connection() as conn:
            if self.backend == "postgres":
                with conn.cursor() as cur:
                    cur.execute(sql, params)
            else:
                conn.execute(sql, params)
            conn.commit()
        return {
            "user_id": user_id,
            "home_city": home_city,
            "work_city": work_city,
            "sensitivity_group": sensitivity_group,
            "pm25_alert_threshold": pm25_alert_threshold,
            "default_activity_minutes": default_activity_minutes,
        }

    def insert_exposure_log(
        self,
        user_id: str,
        city: str,
        activity_type: str,
        started_at_utc: str,
        duration_mins: int,
        avg_pm25: Optional[float],
        avg_no2: Optional[float],
        who_multiple: Optional[float],
        notes: Optional[str] = None,
    ) -> None:
        """Records an outdoor activity exposure entry."""
        sql = adapt_query(
            """
            INSERT INTO exposure_logs (
                user_id, city, activity_type, started_at_utc,
                duration_mins, avg_pm25, avg_no2, who_multiple, notes
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            self.backend,
        )
        params = (
            user_id,
            city,
            activity_type,
            started_at_utc,
            duration_mins,
            avg_pm25,
            avg_no2,
            who_multiple,
            notes,
        )
        with self.get_connection() as conn:
            if self.backend == "postgres":
                with conn.cursor() as cur:
                    cur.execute(sql, params)
            else:
                conn.execute(sql, params)
            conn.commit()

    def record_pipeline_run_start(self, run_id: str, mode: str) -> None:
        """Logs initial pipeline start record."""
        sql = adapt_query(
            """
            INSERT INTO pipeline_runs (
                run_id, execution_mode, status, started_at
            ) VALUES (?, ?, 'STARTED', ?);
            """,
            self.backend,
        )
        params = (run_id, mode, datetime.now(timezone.utc).isoformat())
        with self.get_connection() as conn:
            if self.backend == "postgres":
                with conn.cursor() as cur:
                    cur.execute(sql, params)
            else:
                conn.execute(sql, params)
            conn.commit()

    def record_pipeline_run_completion(
        self,
        run_id: str,
        status: str,
        records_extracted: int,
        records_accepted: int,
        records_quarantined: int,
        records_inserted: int,
        records_updated: int,
        started_at_dt: datetime,
        error_message: Optional[str] = None,
    ) -> None:
        """Updates pipeline run record with final audit metrics."""
        now = datetime.now(timezone.utc)
        elapsed = (now - started_at_dt).total_seconds()
        sql = adapt_query(
            """
            UPDATE pipeline_runs SET
                status = ?,
                records_extracted = ?,
                records_accepted = ?,
                records_quarantined = ?,
                records_inserted = ?,
                records_updated = ?,
                finished_at = ?,
                elapsed_seconds = ?,
                error_message = ?
            WHERE run_id = ?;
            """,
            self.backend,
        )
        params = (
            status,
            records_extracted,
            records_accepted,
            records_quarantined,
            records_inserted,
            records_updated,
            now.isoformat(),
            round(elapsed, 3),
            error_message,
            run_id,
        )
        with self.get_connection() as conn:
            if self.backend == "postgres":
                with conn.cursor() as cur:
                    cur.execute(sql, params)
            else:
                conn.execute(sql, params)
            conn.commit()

    def get_recent_observations(self, limit: int = 10) -> List[Dict[str, Any]]:
        """Queries recent observations for display or test verification."""
        sql = adapt_query(
            """
            SELECT id, city, state, timestamp_local, pm2_5, pm10, provider_aqi, aqi_category, updated_at
            FROM aqi_observations
            ORDER BY timestamp_utc DESC, city ASC
            LIMIT ?;
            """,
            self.backend,
        )
        with self.get_connection() as conn:
            if self.backend == "postgres":
                with conn.cursor() as cur:
                    cur.execute(sql, (limit,))
                    return [dict(r) for r in cur.fetchall()]
            rows = conn.execute(sql, (limit,)).fetchall()
            return [dict(r) for r in rows]

    def get_total_observations_count(self) -> int:
        """Returns total row count of aqi_observations."""
        with self.get_connection() as conn:
            if self.backend == "postgres":
                with conn.cursor() as cur:
                    cur.execute("SELECT COUNT(*) as count FROM aqi_observations;")
                    row = cur.fetchone()
                    return int(row["count"]) if row else 0
            row = conn.execute("SELECT COUNT(*) as count FROM aqi_observations;").fetchone()
            return int(row["count"]) if row else 0

    def get_total_quarantine_count(self) -> int:
        """Returns total row count of aqi_quarantine."""
        with self.get_connection() as conn:
            if self.backend == "postgres":
                with conn.cursor() as cur:
                    cur.execute("SELECT COUNT(*) as count FROM aqi_quarantine;")
                    row = cur.fetchone()
                    return int(row["count"]) if row else 0
            row = conn.execute("SELECT COUNT(*) as count FROM aqi_quarantine;").fetchone()
            return int(row["count"]) if row else 0
