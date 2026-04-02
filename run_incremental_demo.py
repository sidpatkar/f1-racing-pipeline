"""
Run this after run_pipeline.py to see Delta Lake incremental patterns in action.
Simulates new race results arriving and being merged into the existing table.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from pyspark.sql.functions import col, lit, concat, current_timestamp
from src.config import get_spark, SILVER_DIR
from src.silver.incremental import merge_race_results, show_delta_history, time_travel_read


def simulate_new_results(spark):
    race_results = spark.read.format("delta").load(str(SILVER_DIR / "race_results"))

    max_result_id = race_results.agg({"resultId": "max"}).collect()[0][0]

    simulated = (
        race_results
        .filter(col("race_year") == 2023)
        .filter(col("race_round") == 1)
        .limit(10)
        .withColumn("resultId", col("resultId") + lit(max_result_id))
        .withColumn("race_year", lit(2025))
        .withColumn("race_name", lit("Simulated Grand Prix"))
        .withColumn("points", col("points") + lit(5))
    )

    return simulated


def run_incremental_demo():
    print("=" * 60)
    print("  DELTA LAKE INCREMENTAL LOAD DEMO")
    print("=" * 60)

    spark = get_spark()

    try:
        print("\n--- Step 1: Current state ---")
        current = spark.read.format("delta").load(str(SILVER_DIR / "race_results"))
        print(f"  Current row count: {current.count():,}")

        print("\n--- Step 2: Show version history before merge ---")
        show_delta_history(spark, "race_results")

        print("\n--- Step 3: Simulate new incoming race results ---")
        new_results = simulate_new_results(spark)
        print(f"  New rows to merge: {new_results.count()}")

        print("\n--- Step 4: Merge (upsert) new results ---")
        merge_race_results(spark, new_results)

        print("\n--- Step 5: Show version history after merge ---")
        show_delta_history(spark, "race_results")

        print("\n--- Step 6: Time travel - read previous version ---")
        previous = time_travel_read(spark, "race_results", version=0)

        print("\n--- Step 7: Compare row counts ---")
        latest = spark.read.format("delta").load(str(SILVER_DIR / "race_results"))
        print(f"  Version 0 (original): {previous.count():,} rows")
        print(f"  Latest version:       {latest.count():,} rows")

        print("\nIncremental load demo complete.")
    finally:
        spark.stop()


if __name__ == "__main__":
    run_incremental_demo()
