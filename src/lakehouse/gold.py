"""Gold Layer: Star Schema Warehouse (SCD Type 2 + Idempotent Fact Upserts + SQL Window Analytics)."""

import hashlib
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List


DDL = """
CREATE TABLE IF NOT EXISTS dim_city_scd2 (
    city_sk INTEGER PRIMARY KEY AUTOINCREMENT,
    city_id TEXT NOT NULL,
    name TEXT NOT NULL,
    country TEXT NOT NULL,
    region TEXT NOT NULL,
    lat REAL NOT NULL,
    lon REAL NOT NULL,
    attr_hash TEXT NOT NULL,
    effective_from TEXT NOT NULL,
    effective_to TEXT,
    is_current INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS fact_environmental_hourly (
    city_id TEXT NOT NULL,
    timestamp_utc TEXT NOT NULL,
    temperature_c REAL NOT NULL,
    humidity_pct REAL NOT NULL,
    wind_kmh REAL NOT NULL,
    pm2_5 REAL,
    pm10 REAL,
    us_aqi INTEGER,
    loaded_at TEXT NOT NULL,
    PRIMARY KEY (city_id, timestamp_utc)
);

CREATE TABLE IF NOT EXISTS pipeline_watermarks (
    pipeline_name TEXT PRIMARY KEY,
    max_timestamp_utc TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""


def _city_hash(city: Dict[str, Any]) -> str:
    canonical = json.dumps(
        {k: city[k] for k in ("name", "country", "region", "lat", "lon")},
        sort_keys=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


class GoldWarehouse:
    """Analytical Star Schema Warehouse with SCD Type 2 dimensions and SQL window-function views."""

    def __init__(self, db_path: Path) -> None:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self.db_path = db_path
        self.conn = sqlite3.connect(str(db_path))
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(DDL)
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()

    def upsert_cities_scd2(self, cities: List[Dict[str, Any]]) -> Dict[str, int]:
        """Slowly Changing Dimension Type 2: closes changed rows and inserts new current version."""
        now = datetime.now(timezone.utc).isoformat()
        inserted, updated = 0, 0
        cur = self.conn.cursor()

        for city in cities:
            new_hash = _city_hash(city)
            cur.execute(
                "SELECT city_sk, attr_hash FROM dim_city_scd2 WHERE city_id = ? AND is_current = 1",
                (city["city_id"],),
            )
            existing = cur.fetchone()
            if existing is None:
                cur.execute(
                    """INSERT INTO dim_city_scd2
                       (city_id, name, country, region, lat, lon, attr_hash, effective_from, is_current)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)""",
                    (city["city_id"], city["name"], city["country"], city["region"], city["lat"], city["lon"], new_hash, now),
                )
                inserted += 1
            elif existing["attr_hash"] != new_hash:
                cur.execute(
                    "UPDATE dim_city_scd2 SET is_current = 0, effective_to = ? WHERE city_sk = ?",
                    (now, existing["city_sk"]),
                )
                cur.execute(
                    """INSERT INTO dim_city_scd2
                       (city_id, name, country, region, lat, lon, attr_hash, effective_from, is_current)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)""",
                    (city["city_id"], city["name"], city["country"], city["region"], city["lat"], city["lon"], new_hash, now),
                )
                updated += 1

        self.conn.commit()
        return {"scd2_inserted": inserted, "scd2_versioned": updated}

    def merge_facts(self, rows: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Idempotent MERGE/UPSERT into fact_environmental_hourly + watermark update."""
        now = datetime.now(timezone.utc).isoformat()
        cur = self.conn.cursor()
        cur.executemany(
            """INSERT INTO fact_environmental_hourly
               (city_id, timestamp_utc, temperature_c, humidity_pct, wind_kmh, pm2_5, pm10, us_aqi, loaded_at)
               VALUES (:city_id, :timestamp_utc, :temperature_c, :humidity_pct, :wind_kmh, :pm2_5, :pm10, :us_aqi, :loaded_at)
               ON CONFLICT(city_id, timestamp_utc) DO UPDATE SET
                   temperature_c = excluded.temperature_c,
                   humidity_pct  = excluded.humidity_pct,
                   wind_kmh      = excluded.wind_kmh,
                   pm2_5         = excluded.pm2_5,
                   pm10          = excluded.pm10,
                   us_aqi        = excluded.us_aqi,
                   loaded_at     = excluded.loaded_at""",
            [{**r, "loaded_at": now} for r in rows],
        )

        max_ts = max((r["timestamp_utc"] for r in rows), default="")
        if max_ts:
            cur.execute(
                """INSERT INTO pipeline_watermarks (pipeline_name, max_timestamp_utc, updated_at)
                   VALUES ('environmental_lakehouse', ?, ?)
                   ON CONFLICT(pipeline_name) DO UPDATE SET
                       max_timestamp_utc = MAX(max_timestamp_utc, excluded.max_timestamp_utc),
                       updated_at = excluded.updated_at""",
                (max_ts, now),
            )
        self.conn.commit()

        total_rows = cur.execute("SELECT COUNT(*) FROM fact_environmental_hourly").fetchone()[0]
        return {"merged_batch": len(rows), "total_fact_rows": total_rows, "watermark": max_ts}

    def build_gold_analytics(self) -> Dict[str, Any]:
        """Computes SQL Window Function rolling averages, city rankings, and thermal/AQI anomalies."""
        cur = self.conn.cursor()

        # Materialize Gold KPI summary table with SQL RANK() window function
        cur.execute("DROP TABLE IF EXISTS gold_city_kpis")
        cur.execute("""
            CREATE TABLE gold_city_kpis AS
            WITH agg AS (
                SELECT
                    d.city_id,
                    d.name AS city_name,
                    d.region,
                    COUNT(*) AS observations,
                    ROUND(AVG(f.temperature_c), 2) AS avg_temp_c,
                    ROUND(MIN(f.temperature_c), 2) AS min_temp_c,
                    ROUND(MAX(f.temperature_c), 2) AS max_temp_c,
                    ROUND(AVG(f.humidity_pct), 1) AS avg_humidity_pct,
                    ROUND(AVG(f.pm2_5), 2) AS avg_pm2_5,
                    MAX(f.us_aqi) AS peak_us_aqi
                FROM fact_environmental_hourly f
                JOIN dim_city_scd2 d
                  ON f.city_id = d.city_id AND d.is_current = 1
                GROUP BY d.city_id, d.name, d.region
            )
            SELECT
                *,
                RANK() OVER (ORDER BY avg_pm2_5 DESC) AS pollution_rank
            FROM agg
            ORDER BY pollution_rank ASC
        """)

        # Materialize Gold Rolling 6-hour Moving Average & Thermal Delta using SQL Window Functions
        cur.execute("DROP TABLE IF EXISTS gold_rolling_signals")
        cur.execute("""
            CREATE TABLE gold_rolling_signals AS
            SELECT
                city_id,
                timestamp_utc,
                temperature_c,
                ROUND(AVG(temperature_c) OVER (
                    PARTITION BY city_id
                    ORDER BY timestamp_utc
                    ROWS BETWEEN 5 PRECEDING AND CURRENT ROW
                ), 2) AS temp_6h_ma,
                pm2_5,
                ROUND(AVG(pm2_5) OVER (
                    PARTITION BY city_id
                    ORDER BY timestamp_utc
                    ROWS BETWEEN 5 PRECEDING AND CURRENT ROW
                ), 2) AS pm2_5_6h_ma
            FROM fact_environmental_hourly
        """)

        self.conn.commit()
        kpis = [dict(row) for row in cur.execute("SELECT * FROM gold_city_kpis").fetchall()]
        signals = [dict(row) for row in cur.execute("SELECT * FROM gold_rolling_signals").fetchall()]
        return {"city_kpis": kpis, "rolling_rows": len(signals)}
