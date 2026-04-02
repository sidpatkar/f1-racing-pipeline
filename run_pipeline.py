import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from src.config import get_spark, DATA_DIR, DELTA_DIR
from src.bronze.ingest import run_bronze
from src.silver.transform import run_silver
from src.silver.incremental import show_delta_history
from src.gold.analyze import run_gold


def check_data_exists():
    csv_files = list(DATA_DIR.glob("*.csv"))
    if not csv_files:
        print(f"ERROR: No CSV files found in {DATA_DIR}")
        print("Download the Ergast F1 dataset CSVs and place them in data/raw/")
        print("Source: https://www.kaggle.com/datasets/jtrotman/formula-1-race-data")
        sys.exit(1)
    print(f"Found {len(csv_files)} CSV files in {DATA_DIR}")


def run_full_pipeline():
    print("=" * 60)
    print("  F1 RACING DATA PIPELINE")
    print("  Medallion Architecture | PySpark | Delta Lake")
    print("=" * 60)

    check_data_exists()

    start = time.time()
    spark = get_spark()

    try:
        run_bronze(spark)
        run_silver(spark)
        run_gold(spark)

        print("\n=== DELTA LAKE: Version history ===")
        show_delta_history(spark, "race_results")

        elapsed = time.time() - start
        print(f"\nPipeline complete in {elapsed:.1f} seconds.")
    finally:
        spark.stop()


if __name__ == "__main__":
    run_full_pipeline()
