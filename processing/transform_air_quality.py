"""Transforma ficheros históricos de OpenAQ desde GCS y los escribe en BigQuery.
Pensado para ejecutarse en Dataproc Serverless."""
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main(input_path: str, bq_table: str, temp_bucket: str) -> None:
    spark = SparkSession.builder.appName("air_quality_batch").getOrCreate()

    # 1) Leer los CSV comprimidos del data lake (Spark lee .gz directamente)
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(input_path)
    )

    # 2) Limpieza, normalización y renombrado al esquema de BigQuery
    clean = (
        df
        .withColumnRenamed("location_id", "station_id")
        .withColumnRenamed("location", "station_name")
        .withColumnRenamed("units", "unit")
        .withColumn("station_id", F.col("station_id").cast("string"))
        .withColumn("measured_at", F.to_timestamp("datetime"))
        .withColumn("value", F.col("value").cast("double"))
        .withColumn("lat", F.col("lat").cast("double"))
        .withColumn("lon", F.col("lon").cast("double"))
        .dropDuplicates()
        .filter(F.col("value").isNotNull())
        .filter(F.col("value") >= 0)
        .withColumn("source", F.lit("batch"))
        .select(
            "station_id", "station_name", "parameter",
            "value", "unit", "measured_at", "lat", "lon", "source",
        )
    )

    # 3) Escribir a BigQuery (el conector necesita un bucket temporal)
    (
        clean.write
        .format("bigquery")
        .option("table", bq_table)
        .option("temporaryGcsBucket", temp_bucket)
        .mode("append")
        .save()
    )

    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], sys.argv[3])
