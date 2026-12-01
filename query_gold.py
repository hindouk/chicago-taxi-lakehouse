import os
from pathlib import Path
from tempfile import TemporaryDirectory

import boto3
from botocore.config import Config
from pyspark.sql import SparkSession

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["S3_ENDPOINT"],
    config=Config(s3={"addressing_style": "path"}),
)

spark = SparkSession.builder.master("local[2]").appName("Query Gold").getOrCreate()

try:
    with TemporaryDirectory() as temp_dir:
        for table_name in ("daily_kpis", "top_pickup_areas"):
            path = str(Path(temp_dir) / f"{table_name}.parquet")
            s3.download_file("chicago-taxi", f"gold/{table_name}.parquet", path)
            spark.read.parquet(path).createOrReplaceTempView(table_name)

        spark.sql("""
            SELECT trip_date, nombre_trajets, montant_total_usd, duree_moyenne_minutes
            FROM daily_kpis
            ORDER BY trip_date
        """).show(truncate=False)

        spark.sql("""
            SELECT rang, code_zone, nombre_trajets
            FROM top_pickup_areas
            ORDER BY rang
        """).show(truncate=False)
finally:
    spark.stop()