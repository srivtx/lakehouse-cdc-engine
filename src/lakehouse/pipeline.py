"""End-to-end Lakehouse Pipeline Runner + Analytics Dashboard Generator."""

import json
import sqlite3
from pathlib import Path
from typing import Any, Dict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from .bronze import CITIES, ingest_bronze_source
from .gold import GoldWarehouse
from .orchestrator import DAGOrchestrator, DAGTask
from .silver import transform_to_silver


def _read_jsonl(path: Path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def generate_dashboard(db_path: Path, out_png: Path) -> Dict[str, Any]:
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    kpis = [dict(r) for r in conn.execute("SELECT * FROM gold_city_kpis ORDER BY avg_temp_c DESC").fetchall()]
    tokyo = [
        dict(r)
        for r in conn.execute(
            "SELECT timestamp_utc, temperature_c, temp_6h_ma FROM gold_rolling_signals WHERE city_id='TYO' ORDER BY timestamp_utc"
        ).fetchall()
    ]
    conn.close()

    fig, axes = plt.subplots(1, 3, figsize=(16, 4.8), dpi=140)

    # Panel 1: Average Temperature by City
    names = [k["city_name"] for k in kpis]
    temps = [k["avg_temp_c"] for k in kpis]
    axes[0].barh(names[::-1], temps[::-1], color="#2563eb")
    axes[0].set_title("Gold KPI: Avg Temperature (°C)", fontsize=11, fontweight="bold")
    axes[0].set_xlabel("Temperature (°C)")
    axes[0].grid(axis="x", alpha=0.3)

    # Panel 2: Average PM2.5 Air Quality by City
    kpis_aqi = sorted(kpis, key=lambda x: x["avg_pm2_5"] or 0, reverse=True)
    axes[1].barh([k["city_name"] for k in kpis_aqi][::-1], [k["avg_pm2_5"] or 0 for k in kpis_aqi][::-1], color="#dc2626")
    axes[1].set_title("Gold KPI: Avg PM2.5 (µg/m³)", fontsize=11, fontweight="bold")
    axes[1].set_xlabel("PM2.5 (µg/m³)")
    axes[1].grid(axis="x", alpha=0.3)

    # Panel 3: Tokyo SQL Window Function 6h Moving Average
    xs = list(range(len(tokyo)))
    axes[2].plot(xs, [r["temperature_c"] for r in tokyo], alpha=0.55, label="Hourly Raw (°C)", color="#64748b")
    axes[2].plot(xs, [r["temp_6h_ma"] for r in tokyo], linewidth=2.2, label="SQL 6h Rolling Avg", color="#0f766e")
    axes[2].set_title("Tokyo: Hourly vs. SQL 6h Moving Avg", fontsize=11, fontweight="bold")
    axes[2].set_xlabel("Hour Index (UTC)")
    axes[2].set_ylabel("°C")
    axes[2].legend(fontsize=8.5)
    axes[2].grid(alpha=0.3)

    plt.suptitle("Medallion Lakehouse Gold Analytics Dashboard (Live Open-Meteo Multi-API)", fontsize=13, fontweight="bold")
    plt.tight_layout()
    out_png.parent.mkdir(parents=True, exist_ok=True)
    plt.savefig(out_png, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return {"dashboard_png": str(out_png), "cities_plotted": len(kpis)}


def run_live_pipeline(base_dir: Path) -> Dict[str, Any]:
    data_dir = base_dir / "data"
    results_dir = base_dir / "results"
    db_path = data_dir / "gold" / "lakehouse.db"

    dag = DAGOrchestrator("environmental-medallion-lakehouse")

    dag.add_task(DAGTask(
        task_id="bronze_weather",
        fn=lambda ctx: ctx.setdefault("bronze_weather", ingest_bronze_source("weather", data_dir)),
    ))
    dag.add_task(DAGTask(
        task_id="bronze_aqi",
        fn=lambda ctx: ctx.setdefault("bronze_aqi", ingest_bronze_source("air_quality", data_dir)),
    ))

    def _silver(ctx: Dict[str, Any]) -> Dict[str, Any]:
        w_rows = _read_jsonl(Path(ctx["bronze_weather"]["partition"]))
        a_rows = _read_jsonl(Path(ctx["bronze_aqi"]["partition"]))
        res = transform_to_silver(w_rows, a_rows, data_dir)
        ctx["silver_rows"] = res.pop("rows")
        return res

    dag.add_task(DAGTask(
        task_id="silver_join_dq",
        depends_on=["bronze_weather", "bronze_aqi"],
        fn=_silver,
    ))

    def _gold(ctx: Dict[str, Any]) -> Dict[str, Any]:
        wh = GoldWarehouse(db_path)
        try:
            scd_meta = wh.upsert_cities_scd2(CITIES)
            fact_meta = wh.merge_facts(ctx["silver_rows"])
            analytics = wh.build_gold_analytics()
            ctx["city_kpis"] = analytics["city_kpis"]
            return {**scd_meta, **fact_meta, "rolling_rows": analytics["rolling_rows"]}
        finally:
            wh.close()

    dag.add_task(DAGTask(
        task_id="gold_star_schema_sql",
        depends_on=["silver_join_dq"],
        fn=_gold,
    ))

    dag.add_task(DAGTask(
        task_id="publish_dashboard",
        depends_on=["gold_star_schema_sql"],
        fn=lambda ctx: generate_dashboard(db_path, results_dir / "lakehouse_dashboard.png"),
    ))

    ctx: Dict[str, Any] = {}
    run_report = dag.run(ctx)
    run_report["city_kpis"] = ctx["city_kpis"]

    results_dir.mkdir(parents=True, exist_ok=True)
    (results_dir / "run_report.json").write_text(json.dumps(run_report, indent=2), encoding="utf-8")
    return run_report


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[2]
    report = run_live_pipeline(root)
    print(json.dumps(report, indent=2))
