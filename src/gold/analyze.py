from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum as spark_sum, count, avg, desc, rank, dense_rank,
    when, round as spark_round, current_timestamp
)
from pyspark.sql.window import Window

from src.config import SILVER_DIR, GOLD_DIR


def read_silver(spark: SparkSession, table_name: str):
    return spark.read.format("delta").load(str(SILVER_DIR / table_name))


def dominant_drivers(spark: SparkSession):
    race_results = read_silver(spark, "race_results")

    driver_stats = (
        race_results
        .groupBy("driverId", "driver_name", "driver_nationality")
        .agg(
            count("resultId").alias("total_races"),
            spark_sum("points").alias("total_points"),
            spark_sum(when(col("position") == 1, 1).otherwise(0)).alias("wins"),
            spark_sum(when(col("position") <= 3, 1).otherwise(0)).alias("podiums"),
            spark_sum(when(col("position") <= 10, 1).otherwise(0)).alias("points_finishes"),
            spark_round(avg("positionOrder"), 2).alias("avg_finish_position"),
        )
        .filter(col("total_races") >= 50)
    )

    window = Window.orderBy(desc("total_points"))
    ranked = (
        driver_stats
        .withColumn("rank", dense_rank().over(window))
        .withColumn(
            "win_rate",
            spark_round(col("wins") / col("total_races") * 100, 2)
        )
        .withColumn(
            "podium_rate",
            spark_round(col("podiums") / col("total_races") * 100, 2)
        )
        .orderBy("rank")
    )

    output_path = str(GOLD_DIR / "dominant_drivers")
    ranked.write.format("delta").mode("overwrite").save(output_path)

    print(f"  dominant_drivers: {ranked.count()} rows")
    ranked.show(20, truncate=False)
    return ranked


def dominant_teams(spark: SparkSession):
    race_results = read_silver(spark, "race_results")

    team_stats = (
        race_results
        .groupBy("constructorId", "constructor_name", "constructor_nationality")
        .agg(
            count("resultId").alias("total_entries"),
            spark_sum("points").alias("total_points"),
            spark_sum(when(col("position") == 1, 1).otherwise(0)).alias("wins"),
            spark_sum(when(col("position") <= 3, 1).otherwise(0)).alias("podiums"),
            spark_round(avg("positionOrder"), 2).alias("avg_finish_position"),
        )
        .filter(col("total_entries") >= 100)
    )

    window = Window.orderBy(desc("total_points"))
    ranked = (
        team_stats
        .withColumn("rank", dense_rank().over(window))
        .withColumn(
            "win_rate",
            spark_round(col("wins") / col("total_entries") * 100, 2)
        )
        .orderBy("rank")
    )

    output_path = str(GOLD_DIR / "dominant_teams")
    ranked.write.format("delta").mode("overwrite").save(output_path)

    print(f"  dominant_teams: {ranked.count()} rows")
    ranked.show(20, truncate=False)
    return ranked


def season_summary(spark: SparkSession):
    standings = read_silver(spark, "driver_standings")

    last_round_window = Window.partitionBy("race_year").orderBy(desc("race_round"))

    season_champions = (
        standings
        .withColumn("rn", dense_rank().over(last_round_window))
        .filter(col("rn") == 1)
        .filter(col("position") == 1)
        .select(
            col("race_year").alias("season"),
            "driver_name",
            "driver_nationality",
            "points",
            "wins",
        )
        .orderBy(desc("season"))
    )

    output_path = str(GOLD_DIR / "season_champions")
    season_champions.write.format("delta").mode("overwrite").save(output_path)

    print(f"  season_champions: {season_champions.count()} rows")
    season_champions.show(30, truncate=False)
    return season_champions


def race_statistics_sql(spark: SparkSession):
    race_results = read_silver(spark, "race_results")
    race_results.createOrReplaceTempView("race_results")

    top_circuits = spark.sql("""
        SELECT
            circuit_name,
            circuit_country,
            COUNT(DISTINCT race_year) AS seasons_hosted,
            COUNT(DISTINCT driver_name) AS unique_drivers,
            ROUND(AVG(laps), 1) AS avg_laps
        FROM race_results
        GROUP BY circuit_name, circuit_country
        HAVING seasons_hosted >= 10
        ORDER BY seasons_hosted DESC
    """)

    output_path = str(GOLD_DIR / "top_circuits")
    top_circuits.write.format("delta").mode("overwrite").save(output_path)

    print(f"  top_circuits (Spark SQL): {top_circuits.count()} rows")
    top_circuits.show(20, truncate=False)

    nationality_dominance = spark.sql("""
        SELECT
            driver_nationality,
            COUNT(DISTINCT driver_name) AS num_drivers,
            SUM(CAST(points AS DOUBLE)) AS total_points,
            SUM(CASE WHEN position = 1 THEN 1 ELSE 0 END) AS total_wins
        FROM race_results
        GROUP BY driver_nationality
        HAVING total_wins > 0
        ORDER BY total_wins DESC
    """)

    output_path = str(GOLD_DIR / "nationality_dominance")
    nationality_dominance.write.format("delta").mode("overwrite").save(output_path)

    print(f"  nationality_dominance (Spark SQL): {nationality_dominance.count()} rows")
    nationality_dominance.show(15, truncate=False)


def run_gold(spark: SparkSession):
    print("\n=== GOLD LAYER: Building analytical tables ===\n")

    GOLD_DIR.mkdir(parents=True, exist_ok=True)

    dominant_drivers(spark)
    dominant_teams(spark)
    season_summary(spark)
    race_statistics_sql(spark)

    print("\nGold analysis complete.")
