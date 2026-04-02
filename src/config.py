from pathlib import Path
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

ROOT_DIR = Path(__file__).parent.parent
DATA_DIR = ROOT_DIR / "data" / "raw"
DELTA_DIR = ROOT_DIR / "delta_lake"

BRONZE_DIR = DELTA_DIR / "bronze"
SILVER_DIR = DELTA_DIR / "silver"
GOLD_DIR = DELTA_DIR / "gold"


def get_spark():
    builder = (
        SparkSession.builder
        .appName("F1RacingPipeline")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()
