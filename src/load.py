# src/load.py
import logging
import sys
from pathlib import Path
import duckdb
import pandas as pd

DB_PATH = "gold/warehouse.duckdb"
LOG_PATH = Path("logs/pipeline.log")
LOG_PATH.parent.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    handlers=[logging.FileHandler(LOG_PATH, encoding="utf-8"), logging.StreamHandler()],
)
logger = logging.getLogger("load")


def load_gold_upsert(day: str) -> int:
    gold_path = Path("gold") / "staging" / f"gold_{day}.parquet"
    if not gold_path.exists():
        raise FileNotFoundError(f"Staging gold file not found: {gold_path}")

    df = pd.read_parquet(gold_path)

    con = duckdb.connect(DB_PATH)
    con.execute("""
        CREATE TABLE IF NOT EXISTS gold_daily_sensors (
            sensor VARCHAR NOT NULL,
            day DATE NOT NULL,
            avg_temp_c DOUBLE NOT NULL,
            max_pm25 DOUBLE NOT NULL,
            hours_pm25_gt_35 INTEGER NOT NULL,
            PRIMARY KEY (sensor, day)
        )
    """)

    con.register("staging_df", df)
    con.execute("""
        INSERT INTO gold_daily_sensors (sensor, day, avg_temp_c, max_pm25, hours_pm25_gt_35)
        SELECT sensor, day, avg_temp_c, max_pm25, hours_pm25_gt_35
        FROM staging_df
        ON CONFLICT (sensor, day) DO UPDATE SET
            avg_temp_c = excluded.avg_temp_c,
            max_pm25 = excluded.max_pm25,
            hours_pm25_gt_35 = excluded.hours_pm25_gt_35
    """)

    total_rows = con.execute("SELECT COUNT(*) FROM gold_daily_sensors").fetchone()[0]
    con.close()
    logger.info(f"LOAD_DONE day={day} upserted_rows={len(df)} total_gold_rows={total_rows}")
    return total_rows


if __name__ == "__main__":
    target_day = sys.argv[1] if len(sys.argv) > 1 else "2026-11-03"
    cnt = load_gold_upsert(target_day)
    print(f"gold_daily_sensors COUNT(*) = {cnt}")
