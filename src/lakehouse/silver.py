"""Silver Layer: Stream join, Data Quality contracts, Dead-Letter Quarantine (DLQ), and deduplication."""

import json
from pathlib import Path
from typing import Any, Dict, List, Tuple


def validate_record(rec: Dict[str, Any]) -> Tuple[bool, str]:
    """Strict data-quality contract for joined environmental telemetry."""
    if not rec.get("city_id") or not rec.get("timestamp_utc"):
        return False, "MISSING_PRIMARY_KEY"
    temp = rec.get("temperature_c")
    hum = rec.get("humidity_pct")
    wind = rec.get("wind_kmh")
    if temp is None or hum is None or wind is None:
        return False, "NULL_METRIC"
    try:
        temp_f, hum_f, wind_f = float(temp), float(hum), float(wind)
    except (TypeError, ValueError):
        return False, "TYPE_CAST_ERROR"
    if not (-90.0 <= temp_f <= 65.0):
        return False, f"OUT_OF_RANGE_TEMP:{temp_f}"
    if not (0.0 <= hum_f <= 100.0):
        return False, f"OUT_OF_RANGE_HUMIDITY:{hum_f}"
    if wind_f < 0.0 or wind_f > 400.0:
        return False, f"OUT_OF_RANGE_WIND:{wind_f}"
    return True, "OK"


def transform_to_silver(
    weather_records: List[Dict[str, Any]],
    aqi_records: List[Dict[str, Any]],
    data_dir: Path,
) -> Dict[str, Any]:
    """Joins weather + air-quality streams, deduplicates, quarantines invalid records, writes Silver JSONL."""
    aqi_index: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for a in aqi_records:
        key = (str(a.get("city_id", "")), str(a.get("timestamp_utc", "")))
        aqi_index[key] = a

    valid_map: Dict[Tuple[str, str], Dict[str, Any]] = {}
    quarantine: List[Dict[str, Any]] = []
    duplicates_dropped = 0

    for w in weather_records:
        ok, reason = validate_record(w)
        if not ok:
            quarantine.append({"reason": reason, "raw_record": w})
            continue

        key = (str(w["city_id"]), str(w["timestamp_utc"]))
        if key in valid_map:
            duplicates_dropped += 1
            continue

        aqi = aqi_index.get(key, {})
        pm25 = aqi.get("pm2_5")
        pm10 = aqi.get("pm10")
        us_aqi = aqi.get("us_aqi")

        valid_map[key] = {
            "city_id": key[0],
            "timestamp_utc": key[1],
            "temperature_c": round(float(w["temperature_c"]), 2),
            "humidity_pct": round(float(w["humidity_pct"]), 2),
            "wind_kmh": round(float(w["wind_kmh"]), 2),
            "pm2_5": round(float(pm25), 2) if pm25 is not None else None,
            "pm10": round(float(pm10), 2) if pm10 is not None else None,
            "us_aqi": int(us_aqi) if us_aqi is not None else None,
        }

    silver_dir = data_dir / "silver"
    quarantine_dir = data_dir / "quarantine"
    silver_dir.mkdir(parents=True, exist_ok=True)
    quarantine_dir.mkdir(parents=True, exist_ok=True)

    silver_file = silver_dir / "environmental_hourly.jsonl"
    dlq_file = quarantine_dir / "dlq.jsonl"

    sorted_rows = sorted(valid_map.values(), key=lambda r: (r["city_id"], r["timestamp_utc"]))
    silver_file.write_text(
        "\n".join(json.dumps(r, separators=(",", ":")) for r in sorted_rows) + ("\n" if sorted_rows else ""),
        encoding="utf-8",
    )
    dlq_file.write_text(
        "\n".join(json.dumps(q, separators=(",", ":")) for q in quarantine) + ("\n" if quarantine else ""),
        encoding="utf-8",
    )

    return {
        "silver_file": str(silver_file),
        "dlq_file": str(dlq_file),
        "valid_records": len(sorted_rows),
        "quarantined_records": len(quarantine),
        "duplicates_dropped": duplicates_dropped,
        "rows": sorted_rows,
    }
