from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import current_timestamp
from delta.tables import DeltaTable

from src.config import SILVER_DIR


def merge_race_results(spark: SparkSession, new_results: DataFrame):
    """
    Demonstrates incremental load using Delta Lake MERGE.
    New race results are upserted - existing rows update, new rows insert.
    """
    target_path = str(SILVER_DIR / "race_results")

    if not DeltaTable.isDeltaTable(spark, target_path):
        print("  No existing table found - performing initial full load")
        new_results.write.format("delta").mode("overwrite").save(target_path)
        print(f"  Inserted {new_results.count():,} rows")
        return

    target = DeltaTable.forPath(spark, target_path)

    incoming = new_results.withColumn("updated_timestamp", current_timestamp())

    (
        target.alias("existing")
        .merge(
            incoming.alias("incoming"),
            "existing.resultId = incoming.resultId"
        )
        .whenMatchedUpdate(set={
            "position":          "incoming.position",
            "positionOrder":     "incoming.positionOrder",
            "points":            "incoming.points",
            "laps":              "incoming.laps",
            "finish_time":       "incoming.finish_time",
            "finish_milliseconds": "incoming.finish_milliseconds",
            "fastestLapTime":    "incoming.fastestLapTime",
            "fastestLapSpeed":   "incoming.fastestLapSpeed",
            "fastest_lap_rank":  "incoming.fastest_lap_rank",
            "statusId":          "incoming.statusId",
            "created_timestamp": "incoming.updated_timestamp",
        })
        .whenNotMatchedInsertAll()
        .execute()
    )

    final_count = spark.read.format("delta").load(target_path).count()
    print(f"  Merge complete. Total rows: {final_count:,}")


def show_delta_history(spark: SparkSession, table_name: str = "race_results"):
    target_path = str(SILVER_DIR / table_name)

    if not DeltaTable.isDeltaTable(spark, target_path):
        print(f"  No Delta table found at {table_name}")
        return

    dt = DeltaTable.forPath(spark, target_path)
    history = dt.history()

    print(f"\n  Version history for {table_name}:")
    history.select("version", "timestamp", "operation", "operationMetrics").show(truncate=False)


def time_travel_read(spark: SparkSession, table_name: str, version: int):
    target_path = str(SILVER_DIR / table_name)

    df = (
        spark.read
        .format("delta")
        .option("versionAsOf", version)
        .load(target_path)
    )

    print(f"  Reading {table_name} at version {version}: {df.count():,} rows")
    return df
