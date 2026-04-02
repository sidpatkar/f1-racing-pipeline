from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, concat, lit, when, year as spark_year,
    current_timestamp
)

from src.config import BRONZE_DIR, SILVER_DIR


def read_bronze(spark: SparkSession, table_name: str):
    return spark.read.format("delta").load(str(BRONZE_DIR / table_name))


def build_race_results(spark: SparkSession):
    results = read_bronze(spark, "results")
    drivers = read_bronze(spark, "drivers")
    constructors = read_bronze(spark, "constructors")
    races = read_bronze(spark, "races")
    circuits = read_bronze(spark, "circuits")

    race_results = (
        results
        .join(drivers, "driverId")
        .join(constructors, "constructorId")
        .join(races, "raceId")
        .join(circuits, races["circuitId"] == circuits["circuitId"])
        .select(
            results["resultId"],
            races["raceId"],
            races["year"].alias("race_year"),
            races["round"].alias("race_round"),
            races["name"].alias("race_name"),
            races["date"].alias("race_date"),
            circuits["name"].alias("circuit_name"),
            circuits["location"].alias("circuit_location"),
            circuits["country"].alias("circuit_country"),
            results["driverId"],
            concat(drivers["forename"], lit(" "), drivers["surname"]).alias("driver_name"),
            drivers["code"].alias("driver_code"),
            drivers["nationality"].alias("driver_nationality"),
            results["constructorId"],
            constructors["name"].alias("constructor_name"),
            constructors["nationality"].alias("constructor_nationality"),
            results["grid"],
            results["position"],
            results["positionOrder"],
            results["points"],
            results["laps"],
            results["time"].alias("finish_time"),
            results["milliseconds"].alias("finish_milliseconds"),
            results["fastestLap"],
            results["fastestLapTime"],
            results["fastestLapSpeed"],
            results["rank"].alias("fastest_lap_rank"),
            results["statusId"],
        )
        .withColumn("created_timestamp", current_timestamp())
    )

    output_path = str(SILVER_DIR / "race_results")
    race_results.write.format("delta").mode("overwrite").save(output_path)

    count = race_results.count()
    print(f"  race_results: {count:,} rows")
    return race_results


def build_driver_standings(spark: SparkSession):
    standings = read_bronze(spark, "driver_standings")
    drivers = read_bronze(spark, "drivers")
    races = read_bronze(spark, "races")

    enriched = (
        standings
        .join(drivers, "driverId")
        .join(races, "raceId")
        .select(
            standings["driverStandingsId"],
            races["year"].alias("race_year"),
            races["round"].alias("race_round"),
            races["name"].alias("race_name"),
            standings["driverId"],
            concat(drivers["forename"], lit(" "), drivers["surname"]).alias("driver_name"),
            drivers["nationality"].alias("driver_nationality"),
            standings["points"],
            standings["position"],
            standings["wins"],
        )
        .withColumn("created_timestamp", current_timestamp())
    )

    output_path = str(SILVER_DIR / "driver_standings")
    enriched.write.format("delta").mode("overwrite").save(output_path)

    count = enriched.count()
    print(f"  driver_standings: {count:,} rows")
    return enriched


def build_constructor_standings(spark: SparkSession):
    standings = read_bronze(spark, "constructor_standings")
    constructors = read_bronze(spark, "constructors")
    races = read_bronze(spark, "races")

    enriched = (
        standings
        .join(constructors, "constructorId")
        .join(races, "raceId")
        .select(
            standings["constructorStandingsId"],
            races["year"].alias("race_year"),
            races["round"].alias("race_round"),
            races["name"].alias("race_name"),
            standings["constructorId"],
            constructors["name"].alias("constructor_name"),
            constructors["nationality"].alias("constructor_nationality"),
            standings["points"],
            standings["position"],
            standings["wins"],
        )
        .withColumn("created_timestamp", current_timestamp())
    )

    output_path = str(SILVER_DIR / "constructor_standings")
    enriched.write.format("delta").mode("overwrite").save(output_path)

    count = enriched.count()
    print(f"  constructor_standings: {count:,} rows")
    return enriched


def run_silver(spark: SparkSession):
    print("\n=== SILVER LAYER: Transforming and enriching data ===\n")

    SILVER_DIR.mkdir(parents=True, exist_ok=True)

    build_race_results(spark)
    build_driver_standings(spark)
    build_constructor_standings(spark)

    print("\nSilver transformations complete.")
