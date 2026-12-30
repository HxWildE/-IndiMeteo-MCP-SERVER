"""
Transform Stage for AQI India ETL Pipeline.

Normalizes raw heterogeneous air quality API responses into strongly-typed,
validated observation models.

Key Principles:
1. Strict Validation: Invalid timestamps, negative pollutant readings, or out-of-range
   anomalies are routed to Quarantine with explicit rejection reasons.
2. No Silent Imputation: Missing values remain None (SQL NULL); they are NEVER replaced with 0.
3. Separation of Concerns: Provider-calculated AQI is stored explicitly as `provider_aqi`
   and categorized using standard US EPA AQI categories. Local derived metrics are never conflated.
4. Timezone Precision: Local Indian Standard Time (IST, UTC+05:30) timestamps are parsed
   and normalized into consistent ISO-8601 UTC strings for deterministic indexing.
"""

from __future__ import annotations
import json
import logging
from dataclasses import dataclass, asdict
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Optional, Tuple

from aqi_pipeline.config import PipelineConfig, POLLUTANT_VALIDATION_BOUNDS, DEFAULT_INDIAN_CITIES
from aqi_pipeline.logging_config import setup_logger

# Fixed IST timezone offset (+05:30)
IST_TZ = timezone(timedelta(hours=5, minutes=30))


# Official Indian CPCB National AQI (NAQI) linear sub-index breakpoints.
# Units: PM2.5, PM10, NO2, SO2, O3 in µg/m³; CO in mg/m³ (divide Open-Meteo µg/m³ by 1000).
# Format: (conc_low, conc_high, index_low, index_high)
CPCB_BREAKPOINTS: Dict[str, List[Tuple[float, float, int, int]]] = {
    "pm2_5": [
        (0.0, 30.0, 0, 50),
        (30.0, 60.0, 51, 100),
        (60.0, 90.0, 101, 200),
        (90.0, 120.0, 201, 300),
        (120.0, 250.0, 301, 400),
        (250.0, 380.0, 401, 500),
    ],
    "pm10": [
        (0.0, 50.0, 0, 50),
        (50.0, 100.0, 51, 100),
        (100.0, 250.0, 101, 200),
        (250.0, 350.0, 201, 300),
        (350.0, 430.0, 301, 400),
        (430.0, 510.0, 401, 500),
    ],
    "nitrogen_dioxide": [
        (0.0, 40.0, 0, 50),
        (40.0, 80.0, 51, 100),
        (80.0, 180.0, 101, 200),
        (180.0, 280.0, 201, 300),
        (280.0, 400.0, 301, 400),
        (400.0, 520.0, 401, 500),
    ],
    "sulphur_dioxide": [
        (0.0, 40.0, 0, 50),
        (40.0, 80.0, 51, 100),
        (80.0, 380.0, 101, 200),
        (380.0, 800.0, 201, 300),
        (800.0, 1600.0, 301, 400),
        (1600.0, 2400.0, 401, 500),
    ],
    "carbon_monoxide_mg": [
        (0.0, 1.0, 0, 50),
        (1.0, 2.0, 51, 100),
        (2.0, 10.0, 101, 200),
        (10.0, 17.0, 201, 300),
        (17.0, 34.0, 301, 400),
        (34.0, 51.0, 401, 500),
    ],
    "ozone": [
        (0.0, 50.0, 0, 50),
        (50.0, 100.0, 51, 100),
        (100.0, 168.0, 101, 200),
        (168.0, 208.0, 201, 300),
        (208.0, 748.0, 301, 400),
        (748.0, 1000.0, 401, 500),
    ],
}


def get_cpcb_category(naqi: Optional[float]) -> str:
    """Official Indian CPCB National AQI advisory category."""
    if naqi is None:
        return "Unavailable"
    if naqi <= 50:
        return "Good"
    if naqi <= 100:
        return "Satisfactory"
    if naqi <= 200:
        return "Moderate"
    if naqi <= 300:
        return "Poor"
    if naqi <= 400:
        return "Very Poor"
    return "Severe"


def _sub_index(pollutant: str, concentration: float) -> Optional[int]:
    """Computes linear CPCB sub-index for a single pollutant concentration."""
    table = CPCB_BREAKPOINTS.get(pollutant)
    if not table or concentration < 0:
        return None
    for c_lo, c_hi, i_lo, i_hi in table:
        if concentration <= c_hi:
            val = ((i_hi - i_lo) / (c_hi - c_lo)) * (concentration - c_lo) + i_lo
            return max(0, min(500, round(val)))
    return 500


def calculate_cpcb_naqi(
    *,
    pm2_5: Optional[float] = None,
    pm10: Optional[float] = None,
    nitrogen_dioxide: Optional[float] = None,
    sulphur_dioxide: Optional[float] = None,
    carbon_monoxide: Optional[float] = None,
    ozone: Optional[float] = None,
) -> Dict[str, Any]:
    """
    Computes estimated Indian CPCB National AQI (NAQI) from pollutant concentrations.
    Note: Open-Meteo supplies CO in µg/m³; converted to mg/m³ for CPCB breakpoints.
    """
    inputs: Dict[str, Optional[float]] = {
        "pm2_5": pm2_5,
        "pm10": pm10,
        "nitrogen_dioxide": nitrogen_dioxide,
        "sulphur_dioxide": sulphur_dioxide,
        "carbon_monoxide_mg": (carbon_monoxide / 1000.0) if carbon_monoxide is not None else None,
        "ozone": ozone,
    }
    sub_indices: Dict[str, int] = {}
    for key, val in inputs.items():
        if val is None:
            continue
        idx = _sub_index(key, float(val))
        if idx is not None:
            out_name = "carbon_monoxide" if key == "carbon_monoxide_mg" else key
            sub_indices[out_name] = idx

    if not sub_indices:
        return {
            "cpcb_naqi": None,
            "cpcb_category": "Unavailable",
            "dominant_pollutant": None,
            "sub_indices": {},
        }

    dominant = max(sub_indices, key=lambda k: sub_indices[k])
    naqi = sub_indices[dominant]
    return {
        "cpcb_naqi": naqi,
        "cpcb_category": get_cpcb_category(naqi),
        "dominant_pollutant": dominant,
        "sub_indices": sub_indices,
    }


@dataclass
class ObservationRecord:
    """Clean, validated observation ready for analytical storage."""

    city: str
    state: Optional[str]
    zone: Optional[str]
    latitude: float
    longitude: float
    timestamp_local: str
    timestamp_utc: str
    pm2_5: Optional[float]
    pm10: Optional[float]
    carbon_monoxide: Optional[float]
    nitrogen_dioxide: Optional[float]
    sulphur_dioxide: Optional[float]
    ozone: Optional[float]
    provider_aqi: Optional[float]
    aqi_category: str
    data_source: str
    extracted_at_utc: str

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class QuarantineRecord:
    """Rejected observation quarantined for audit and data quality tracking."""

    city: str
    timestamp_local: Optional[str]
    rejection_reason: str
    raw_payload_snippet: str
    quarantined_at_utc: str

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class TransformationResult:
    """Output container for accepted and quarantined observations."""

    accepted: List[ObservationRecord]
    quarantined: List[QuarantineRecord]


class AQITransformer:
    """Transforms and validates raw air quality observation payloads."""

    def __init__(self, config: PipelineConfig, logger: Optional[logging.Logger] = None) -> None:
        self.config = config
        self.logger = logger or setup_logger("aqi_pipeline.transform")

    @staticmethod
    def parse_timestamp(raw_time: Any) -> Tuple[str, str]:
        """
        Parses raw timestamp string and returns (local_iso, utc_iso).
        Expected format from Open-Meteo is ISO 'YYYY-MM-DDTHH:MM' in Asia/Kolkata.
        """
        if not raw_time or not isinstance(raw_time, str):
            raise ValueError(f"Missing or invalid timestamp type: {raw_time}")

        # Remove trailing Z if present and parse
        clean_time = raw_time.strip().rstrip("Z")
        try:
            # Handle YYYY-MM-DDTHH:MM or YYYY-MM-DDTHH:MM:SS
            dt = datetime.fromisoformat(clean_time)
        except Exception as exc:
            raise ValueError(f"Cannot parse timestamp '{raw_time}': {exc}") from exc

        # Attach IST timezone if naive
        if dt.tzinfo is None:
            dt_local = dt.replace(tzinfo=IST_TZ)
        else:
            dt_local = dt.astimezone(IST_TZ)

        # Convert to UTC
        dt_utc = dt_local.astimezone(timezone.utc)

        return dt_local.isoformat(), dt_utc.isoformat()

    @staticmethod
    def validate_pollutant(name: str, raw_value: Any) -> Tuple[bool, Optional[float], Optional[str]]:
        """
        Validates individual pollutant reading against physical boundary rules.
        Missing (None) is allowed and returned as None.
        """
        if raw_value is None:
            return True, None, None

        try:
            val = float(raw_value)
        except (ValueError, TypeError):
            return False, None, f"{name} is not numeric ({raw_value})"

        bounds = POLLUTANT_VALIDATION_BOUNDS.get(name, {"min": 0.0, "max": 100000.0})
        if val < bounds["min"]:
            return False, None, f"{name} ({val}) is negative, below minimum {bounds['min']}"
        if val > bounds["max"]:
            return False, None, f"{name} ({val}) exceeds plausible threshold {bounds['max']}"

        return True, round(val, 2), None

    @staticmethod
    def get_us_aqi_category(aqi: Optional[float]) -> str:
        """
        Determines air quality advisory category based on US EPA AQI standard.
        Note: Clearly distinguished from Indian CPCB National AQI.
        """
        if aqi is None:
            return "Unavailable"
        if aqi <= 50:
            return "Good"
        if aqi <= 100:
            return "Moderate"
        if aqi <= 150:
            return "Unhealthy for Sensitive Groups"
        if aqi <= 200:
            return "Unhealthy"
        if aqi <= 300:
            return "Very Unhealthy"
        return "Hazardous"

    @staticmethod
    def expand_hourly_payload(raw_payload: Dict[str, Any]) -> List[Dict[str, Any]]:
        """
        Expands an Open-Meteo `hourly` array response into a list of single-observation
        payload dicts shaped identically to `current` payloads so transform_all() can
        validate and quarantine every hour uniformly.
        """
        hourly = raw_payload.get("hourly")
        if not isinstance(hourly, dict):
            return []

        times = hourly.get("time") or []
        if not times:
            return []

        fields = [
            "pm2_5",
            "pm10",
            "carbon_monoxide",
            "nitrogen_dioxide",
            "sulphur_dioxide",
            "ozone",
            "us_aqi",
        ]
        meta = raw_payload.get("_metadata") or {}
        lat = raw_payload.get("latitude", 0.0)
        lon = raw_payload.get("longitude", 0.0)

        expanded: List[Dict[str, Any]] = []
        for idx, ts in enumerate(times):
            current: Dict[str, Any] = {"time": ts}
            for f in fields:
                arr = hourly.get(f)
                current[f] = arr[idx] if isinstance(arr, list) and idx < len(arr) else None
            expanded.append(
                {
                    "latitude": lat,
                    "longitude": lon,
                    "current": current,
                    "_metadata": dict(meta),
                }
            )
        return expanded

    def _quarantine(self, city: str, ts: Optional[str], reason: str, payload: Any) -> QuarantineRecord:
        """Helper to construct standardized QuarantineRecord."""
        return QuarantineRecord(
            city=city,
            timestamp_local=ts,
            rejection_reason=reason,
            raw_payload_snippet=json.dumps(payload)[:300],
            quarantined_at_utc=datetime.now(timezone.utc).isoformat(),
        )

    def transform_single(
        self, raw_payload: Dict[str, Any]
    ) -> Tuple[Optional[ObservationRecord], Optional[QuarantineRecord]]:
        """
        Transform a single city payload into an ObservationRecord or QuarantineRecord.
        """
        metadata = raw_payload.get("_metadata", {})
        city = metadata.get("city") or raw_payload.get("city") or "Unknown"
        extracted_at = metadata.get("extracted_at_utc", datetime.now(timezone.utc).isoformat())
        source = metadata.get("source", "open-meteo")

        current = raw_payload.get("current")
        if not current or not isinstance(current, dict):
            current = raw_payload

        # 1. Validate & Parse Timestamp
        raw_time = current.get("time")
        try:
            time_local, time_utc = self.parse_timestamp(raw_time)
        except ValueError as err:
            return None, self._quarantine(city, str(raw_time), f"Timestamp validation failed: {err}", current)

        # 2. Extract Coordinates and Geographic Context
        city_meta = DEFAULT_INDIAN_CITIES.get(city, {})
        lat = float(raw_payload.get("latitude", city_meta.get("latitude", 0.0)))
        lon = float(raw_payload.get("longitude", city_meta.get("longitude", 0.0)))
        state = metadata.get("state") or city_meta.get("state")
        zone = metadata.get("zone") or city_meta.get("zone")

        # 3. Validate Pollutant Values (Strict validation without zero-imputation)
        pollutant_fields = ["pm2_5", "pm10", "carbon_monoxide", "nitrogen_dioxide", "sulphur_dioxide", "ozone", "us_aqi"]
        cleaned_values: Dict[str, Optional[float]] = {}

        for field_name in pollutant_fields:
            is_valid, val, err_reason = self.validate_pollutant(field_name, current.get(field_name))
            if not is_valid:
                return None, self._quarantine(city, time_local, f"Data quality violation: {err_reason}", current)
            cleaned_values[field_name] = val

        # Check that at least one major pollutant is present
        if all(cleaned_values[k] is None for k in ("pm2_5", "pm10", "us_aqi")):
            return None, self._quarantine(city, time_local, "Empty observation: all core pollutants (PM2.5, PM10, AQI) are missing", current)

        provider_aqi = cleaned_values["us_aqi"]
        category = self.get_us_aqi_category(provider_aqi)

        record = ObservationRecord(
            city=city,
            state=state,
            zone=zone,
            latitude=lat,
            longitude=lon,
            timestamp_local=time_local,
            timestamp_utc=time_utc,
            pm2_5=cleaned_values["pm2_5"],
            pm10=cleaned_values["pm10"],
            carbon_monoxide=cleaned_values["carbon_monoxide"],
            nitrogen_dioxide=cleaned_values["nitrogen_dioxide"],
            sulphur_dioxide=cleaned_values["sulphur_dioxide"],
            ozone=cleaned_values["ozone"],
            provider_aqi=provider_aqi,
            aqi_category=category,
            data_source=source,
            extracted_at_utc=extracted_at,
        )
        return record, None

    def transform_all(self, raw_payloads: List[Dict[str, Any]]) -> TransformationResult:
        """
        Processes a list of raw city payloads into accepted and quarantined records.
        """
        accepted: List[ObservationRecord] = []
        quarantined: List[QuarantineRecord] = []

        for payload in raw_payloads:
            rec, quar = self.transform_single(payload)
            if rec:
                accepted.append(rec)
            if quar:
                self.logger.warning(
                    f"Quarantined observation for {quar.city}: {quar.rejection_reason}"
                )
                quarantined.append(quar)

        self.logger.info(
            f"Transformation complete. Accepted: {len(accepted)}, Quarantined: {len(quarantined)}"
        )
        return TransformationResult(accepted=accepted, quarantined=quarantined)
