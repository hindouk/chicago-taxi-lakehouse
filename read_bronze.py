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
    finally:
        spark.stop()
