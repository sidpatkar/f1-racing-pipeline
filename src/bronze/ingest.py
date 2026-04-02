from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name

from src.config import DATA_DIR, BRONZE_DIR
from src.bronze.schemas import ALL_TABLES


def ingest_table(spark: SparkSession, table_name: str, filename: str, schema):
    filepath = DATA_DIR / filename

    if not filepath.exists():
        print(f"  SKIP {table_name} - file not found: {filename}")
        return None

    df = (
        spark.read
        .option("header", True)
        .option("nullValue", "\\N")
        .schema(schema)
        .csv(str(filepath))
    )

    df = (
        df.withColumn("ingestion_timestamp", current_timestamp())
          .withColumn("source_file", input_file_name())
    )

    output_path = str(BRONZE_DIR / table_name)
    df.write.format("delta").mode("overwrite").save(output_path)

    count = df.count()
    print(f"  {table_name}: {count:,} rows")
    return df


def run_bronze(spark: SparkSession):
    print("\n=== BRONZE LAYER: Ingesting raw CSVs to Delta ===\n")

    BRONZE_DIR.mkdir(parents=True, exist_ok=True)

    for table_name, (filename, schema) in ALL_TABLES.items():
        ingest_table(spark, table_name, filename, schema)

    print("\nBronze ingestion complete.")
