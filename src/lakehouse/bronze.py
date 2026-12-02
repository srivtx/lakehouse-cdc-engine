"""Bronze Layer: Live dual-API ingestion (Weather + Air Quality) with SHA-256 checksums & partitioning."""

import hashlib
import json
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

CITIES: List[Dict[str, Any]] = [
    {"city_id": "TYO", "name": "Tokyo", "country": "Japan", "lat": 35.6762, "lon": 139.6503, "region": "APAC"},
    {"city_id": "NYC", "name": "New York", "country": "USA", "lat": 40.7128, "lon": -74.0060, "region": "AMER"},
    {"city_id": "LON", "name": "London", "country": "UK", "lat": 51.5072, "lon": -0.1276, "region": "EMEA"},
    {"city_id": "BOM", "name": "Mumbai", "country": "India", "lat": 19.0760, "lon": 72.8777, "region": "APAC"},
    {"city_id": "SIN", "name": "Singapore", "country": "Singapore", "lat": 1.3521, "lon": 103.8198, "region": "APAC"},
    {"city_id": "BER", "name": "Berlin", "country": "Germany", "lat": 52.5200, "lon": 13.4050, "region": "EMEA"},
    {"city_id": "SYD", "name": "Sydney", "country": "Australia", "lat": -33.8688, "lon": 151.2093, "region": "APAC"},
    {"city_id": "SFO", "name": "San Francisco", "country": "USA", "lat": 37.7749, "lon": -122.4194, "region": "AMER"},
]


def _fetch_json(url: str, timeout: float = 15.0) -> Dict[str, Any]:
    req = urllib.request.Request(url, headers={"User-Agent": "lakehouse-cdc-engine/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def ingest_bronze_source(source_name: str, data_dir: Path, past_days: int = 2) -> Dict[str, Any]:
    """Fetches live hourly records from Open-Meteo and writes Hive-partitioned immutable JSONL."""
    ingest_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    part_dir = data_dir / "bronze" / f"source={source_name}" / f"ingest_date={ingest_date}"
    part_dir.mkdir(parents=True, exist_ok=True)
    out_file = part_dir / "part-000.jsonl"

    records: List[Dict[str, Any]] = []
    for city in CITIES:
        if source_name == "weather":
            url = (
                f"https://api.open-meteo.com/v1/forecast?"
                f"latitude={city['lat']}&longitude={city['lon']}"
                f"&hourly=temperature_2m,relative_humidity_2m,wind_speed_10m"
                f"&past_days={past_days}&forecast_days=1&timezone=UTC"
            )
            payload = _fetch_json(url)
            hourly = payload["hourly"]
            for ts, temp, hum, wind in zip(
                hourly["time"],
                hourly["temperature_2m"],
                hourly["relative_humidity_2m"],
                hourly["wind_speed_10m"],
            ):
                records.append({
                    "city_id": city["city_id"],
                    "timestamp_utc": ts,
                    "temperature_c": temp,
                    "humidity_pct": hum,
                    "wind_kmh": wind,
                })
        elif source_name == "air_quality":
            url = (
                f"https://air-quality-api.open-meteo.com/v1/air-quality?"
                f"latitude={city['lat']}&longitude={city['lon']}"
                f"&hourly=pm2_5,pm10,us_aqi"
                f"&past_days={past_days}&forecast_days=1&timezone=UTC"
            )
            payload = _fetch_json(url)
            hourly = payload["hourly"]
            for ts, pm25, pm10, aqi in zip(
                hourly["time"],
                hourly["pm2_5"],
                hourly["pm10"],
                hourly["us_aqi"],
            ):
                records.append({
                    "city_id": city["city_id"],
                    "timestamp_utc": ts,
                    "pm2_5": pm25,
                    "pm10": pm10,
                    "us_aqi": aqi,
                })
        else:
            raise ValueError(f"Unknown bronze source: {source_name}")

    content = "\n".join(json.dumps(r, separators=(",", ":")) for r in records) + "\n"
    out_file.write_text(content, encoding="utf-8")
    checksum = hashlib.sha256(content.encode("utf-8")).hexdigest()

    return {
        "source": source_name,
        "partition": str(out_file),
        "records": len(records),
        "sha256": checksum[:16],
    }
