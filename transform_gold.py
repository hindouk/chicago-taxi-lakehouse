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

spark = SparkSession.builder.master("local[2]").appName("Taxi Gold").getOrCreate()

try:
    with TemporaryDirectory() as temp_dir:
        parquet_path = str(Path(temp_dir) / "trips.parquet")
        s3.download_file("chicago-taxi", "silver/trips.parquet", parquet_path)

        silver = spark.read.parquet(parquet_path)
        silver.createOrReplaceTempView("trips")

        daily_kpis = spark.sql("""
            SELECT
                trip_date,
                COUNT(*) AS nombre_trajets,
                SUM(trip_total) AS montant_total_usd,
                COUNT(trip_total) AS trajets_avec_montant,
                ROUND(AVG(trip_seconds) / 60.0, 2) AS duree_moyenne_minutes,
                COUNT(trip_seconds) AS trajets_avec_duree
            FROM trips
            GROUP BY trip_date
            ORDER BY trip_date
        """)

        print("\nIndicateurs par jour")
        daily_kpis.show(truncate=False)

        top_pickup_areas = spark.sql("""
            WITH zone_counts AS (
                SELECT
                    pickup_community_area AS code_zone,
                    COUNT(*) AS nombre_trajets
                FROM trips
                WHERE pickup_community_area IS NOT NULL
                GROUP BY pickup_community_area
            )
            SELECT
                ROW_NUMBER() OVER (
                    ORDER BY nombre_trajets DESC, code_zone ASC
                ) AS rang,
                code_zone,
                nombre_trajets
            FROM zone_counts
            ORDER BY rang
            LIMIT 10
        """)

        print("\nTop 10 des zones de prise en charge")
        top_pickup_areas.show(truncate=False)
        for table_name, dataframe in (
            ("daily_kpis", daily_kpis),
            ("top_pickup_areas", top_pickup_areas),
        ):
            output_dir = Path(temp_dir) / table_name
            dataframe.coalesce(1).write.parquet(str(output_dir))

            parquet_file = next(output_dir.glob("part-*.parquet"))
            row_count = spark.read.parquet(str(output_dir)).count()

            object_key = f"gold/{table_name}.parquet"
            s3.upload_file(str(parquet_file), "chicago-taxi", object_key)
            print(f"Gold enregistre dans MinIO : {object_key} ({row_count} lignes)")
finally:
    spark.stop()