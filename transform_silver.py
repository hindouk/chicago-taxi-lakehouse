import os
from pathlib import Path
from tempfile import TemporaryDirectory

import boto3
from botocore.config import Config
from pyspark.sql import SparkSession, functions as F

bucket = "chicago-taxi"
prefix = "bronze/full-day/"

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["S3_ENDPOINT"],
    config=Config(s3={"addressing_style": "path"}),
)

with TemporaryDirectory() as directory:
    files = []
    paginator = s3.get_paginator("list_objects_v2")

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.endswith(".csv"):
                continue

            target = Path(directory) / key.removeprefix(prefix)
            target.parent.mkdir(parents=True, exist_ok=True)
            s3.download_file(bucket, key, str(target))
            files.append(str(target))

    if not files:
        raise RuntimeError(f"Aucun CSV dans {bucket}/{prefix}")

    print(f"Fichiers CSV lus depuis MinIO : {len(files)}")

    spark = SparkSession.builder.master("local[2]").appName("Read Bronze").getOrCreate()
    try:
        bronze = spark.read.option("header", "true").option("mode", "FAILFAST").csv(files)
        trip_date = F.substring("trip_start_timestamp", 1, 10)

        bronze.groupBy(trip_date.alias("trip_date")).count().orderBy("trip_date").show()
        print(f"Total Bronze lu par Spark : {bronze.count()} trajets")
        typed = (
        bronze
            .withColumn("trip_start_timestamp", F.col("trip_start_timestamp").try_cast("timestamp_ntz"))
            .withColumn("trip_date", F.to_date("trip_start_timestamp"))
            .withColumn("trip_seconds", F.col("trip_seconds").try_cast("int"))
            .withColumn("trip_total", F.col("trip_total").try_cast("decimal(12,2)"))
            .withColumn("pickup_community_area", F.col("pickup_community_area").try_cast("int"))
        )

        typed.select(
            "trip_date", "trip_start_timestamp", "trip_seconds",
            "trip_total", "pickup_community_area",
        ).printSchema()

        typed.select(
            "trip_date", "trip_start_timestamp", "trip_seconds",
            "trip_total", "pickup_community_area",
            ).show(5, truncate=False)
        trip_id = F.trim(F.col("trip_id"))
        valid_id = trip_id.isNotNull() & (trip_id != "")

        typed.agg(
            F.count("*").alias("total_lignes"),
            F.count(F.when(~valid_id, 1)).alias("id_manquants"),
            F.count(F.when(F.col("trip_start_timestamp").isNull(), 1)).alias("debut_null"),
            F.count(F.when(F.col("trip_seconds").isNull(), 1)).alias("duree_nulle"),
            F.count(F.when(F.col("trip_total").isNull(), 1)).alias("montant_null"),
            F.count(F.when(F.col("pickup_community_area").isNull(), 1)).alias("zone_nulle"),
            (
                F.count(F.when(valid_id, 1))
                - F.countDistinct(F.when(valid_id, trip_id))
            ).alias("lignes_en_doublon"),
        ).show(vertical=True)
        import os
        from pathlib import Path
        from tempfile import TemporaryDirectory

        import boto3
        from botocore.config import Config

        silver = (
            typed
            .filter(valid_id & F.col("trip_start_timestamp").isNotNull())
            .withColumn("trip_id", trip_id)
            .dropDuplicates(["trip_id"])
        )

        silver_s3 = boto3.client(
            "s3",
            endpoint_url=os.environ["S3_ENDPOINT"],
            config=Config(s3={"addressing_style": "path"}),
        )

        with TemporaryDirectory() as temp_dir:
            parquet_dir = Path(temp_dir) / "trips"
            silver.coalesce(1).write.parquet(str(parquet_dir))

            parquet_file = next(parquet_dir.glob("part-*.parquet"))
            saved_count = spark.read.parquet(str(parquet_dir)).count()

            silver_s3.upload_file(
                str(parquet_file), "chicago-taxi", "silver/trips.parquet"
            )
            print(f"Silver enregistre dans MinIO : {saved_count} trajets")
    finally:
       spark.stop()
