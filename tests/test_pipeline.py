import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from lakehouse import DAGOrchestrator, DAGTask, GoldWarehouse, transform_to_silver


class TestLakehouseCDCEngine(unittest.TestCase):
    def test_dag_topological_order_and_cycle_detection(self):
        dag = DAGOrchestrator("test-dag")
        executed = []
        dag.add_task(DAGTask("gold", lambda c: executed.append("gold"), depends_on=["silver"]))
        dag.add_task(DAGTask("silver", lambda c: executed.append("silver"), depends_on=["bronze"]))
        dag.add_task(DAGTask("bronze", lambda c: executed.append("bronze")))
        report = dag.run()
        self.assertEqual(report["status"], "SUCCESS")
        self.assertEqual(executed, ["bronze", "silver", "gold"])

        cyclic = DAGOrchestrator("cycle")
        cyclic.add_task(DAGTask("a", lambda c: {}, depends_on=["b"]))
        cyclic.add_task(DAGTask("b", lambda c: {}, depends_on=["a"]))
        with self.assertRaises(ValueError):
            cyclic.topological_order()

    def test_silver_dlq_quarantine_and_deduplication(self):
        with tempfile.TemporaryDirectory() as tmp:
            weather = [
                {"city_id": "TYO", "timestamp_utc": "2026-12-01T00:00", "temperature_c": 14.2, "humidity_pct": 60, "wind_kmh": 12},
                # Duplicate record
                {"city_id": "TYO", "timestamp_utc": "2026-12-01T00:00", "temperature_c": 14.2, "humidity_pct": 60, "wind_kmh": 12},
                # Out-of-range corrupt temperature -> DLQ
                {"city_id": "TYO", "timestamp_utc": "2026-12-01T01:00", "temperature_c": 999.0, "humidity_pct": 50, "wind_kmh": 10},
                # Missing primary key -> DLQ
                {"city_id": "", "timestamp_utc": "2026-12-01T02:00", "temperature_c": 15.0, "humidity_pct": 55, "wind_kmh": 9},
            ]
            aqi = [{"city_id": "TYO", "timestamp_utc": "2026-12-01T00:00", "pm2_5": 9.5, "pm10": 15.0, "us_aqi": 38}]
            res = transform_to_silver(weather, aqi, Path(tmp))
            self.assertEqual(res["valid_records"], 1)
            self.assertEqual(res["duplicates_dropped"], 1)
            self.assertEqual(res["quarantined_records"], 2)
            self.assertEqual(res["rows"][0]["pm2_5"], 9.5)

    def test_gold_scd2_versioning_idempotent_upsert_and_window_sql(self):
        with tempfile.TemporaryDirectory() as tmp:
            wh = GoldWarehouse(Path(tmp) / "wh.db")
            try:
                # 1. Initial SCD2 insert
                c1 = [{"city_id": "TYO", "name": "Tokyo", "country": "Japan", "region": "APAC", "lat": 35.67, "lon": 139.65}]
                r1 = wh.upsert_cities_scd2(c1)
                self.assertEqual(r1, {"scd2_inserted": 1, "scd2_versioned": 0})

                # 2. Attribute change triggers SCD Type 2 versioning (closes old row, opens new)
                c2 = [{"city_id": "TYO", "name": "Tokyo Metro", "country": "Japan", "region": "APAC-East", "lat": 35.67, "lon": 139.65}]
                r2 = wh.upsert_cities_scd2(c2)
                self.assertEqual(r2, {"scd2_inserted": 0, "scd2_versioned": 1})
                versions = wh.conn.execute("SELECT is_current, name FROM dim_city_scd2 WHERE city_id='TYO' ORDER BY city_sk").fetchall()
                self.assertEqual(len(versions), 2)
                self.assertEqual((versions[0]["is_current"], versions[0]["name"]), (0, "Tokyo"))
                self.assertEqual((versions[1]["is_current"], versions[1]["name"]), (1, "Tokyo Metro"))

                # 3. Idempotent fact MERGE/UPSERT (running twice yields identical row count)
                rows = [
                    {"city_id": "TYO", "timestamp_utc": f"2026-12-01T0{h}:00", "temperature_c": 10.0 + h, "humidity_pct": 55.0, "wind_kmh": 10.0, "pm2_5": 8.0 + h, "pm10": 14.0, "us_aqi": 35}
                    for h in range(6)
                ]
                m1 = wh.merge_facts(rows)
                m2 = wh.merge_facts(rows)
                self.assertEqual(m1["total_fact_rows"], 6)
                self.assertEqual(m2["total_fact_rows"], 6)

                # 4. Gold SQL Window Functions
                gold = wh.build_gold_analytics()
                self.assertEqual(len(gold["city_kpis"]), 1)
                self.assertEqual(gold["city_kpis"][0]["city_name"], "Tokyo Metro")
                self.assertEqual(gold["rolling_rows"], 6)
            finally:
                wh.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
