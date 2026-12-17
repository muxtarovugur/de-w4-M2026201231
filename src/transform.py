# src/transform.py
import json
import logging
import sys
from pathlib import Path
import pandas as pd

LOG_PATH = Path("logs/pipeline.log")
LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    handlers=[logging.FileHandler(LOG_PATH, encoding="utf-8"), logging.StreamHandler()],
)
logger = logging.getLogger("transform")


def transform_day(day: str) -> tuple[str, str]:
    bronze_dir = Path("bronze") / day
    page_files = sorted(bronze_dir.glob("page_*.json"))
    if not page_files:
        raise FileNotFoundError(f"No bronze files found in {bronze_dir}")

    records = []
    for pf in page_files:
        with open(pf, "r", encoding="utf-8") as f:
            data = json.load(f)
            records.extend(data.get("items", []))

    df = pd.DataFrame(records)
    df["sensor"] = df["sensor"].astype("string")
    df["city"] = df["city"].astype("string")
    df["ts"] = pd.to_datetime(df["ts"])
    df["temp_c"] = df["temp_c"].astype("float64")
    df["pm25"] = df["pm25"].astype("float64")
    df["day"] = df["ts"].dt.date

    silver_dir = Path("silver") / f"day={day}"
    silver_dir.mkdir(parents=True, exist_ok=True)
    silver_path = silver_dir / "readings.parquet"
    df.to_parquet(silver_path, index=False, compression="zstd")

    gold_df = (
        df.groupby(["sensor", "day"], as_index=False)
        .agg(
            avg_temp_c=("temp_c", "mean"),
            max_pm25=("pm25", "max"),
            hours_pm25_gt_35=("pm25", lambda s: int((s > 35).sum())),
        )
    )
    gold_df["avg_temp_c"] = gold_df["avg_temp_c"].round(2)
    gold_df["max_pm25"] = gold_df["max_pm25"].round(1)

    gold_dir = Path("gold") / "staging"
    gold_dir.mkdir(parents=True, exist_ok=True)
    gold_path = gold_dir / f"gold_{day}.parquet"
    gold_df.to_parquet(gold_path, index=False)

    logger.info(f"TRANSFORM_DONE day={day} silver_rows={len(df)} gold_rows={len(gold_df)}")
    return str(silver_path), str(gold_path)


if __name__ == "__main__":
    target_day = sys.argv[1] if len(sys.argv) > 1 else "2026-11-03"
    transform_day(target_day)
