import os
import csv
from io import StringIO
from urllib.parse import urlencode
from urllib.request import urlopen
from datetime import date, timedelta

import boto3
from botocore.config import Config

api_url = "https://data.cityofchicago.org/resource/wrvz-psew.csv"
bucket = "chicago-taxi"
day = "2023-10-01"
next_day = "2023-10-02"

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["S3_ENDPOINT"],
    config=Config(s3={"addressing_style": "path"}),
)

start_date = date(2023, 10, 1)
end_date = date(2023, 10, 6)
page_size = 10_000
grand_total = 0
day = start_date

while day < end_date:
    next_day = day + timedelta(days=1)
    offset = 0
    daily_total = 0

    while True:
        query = urlencode({
            "$where": (
                f"trip_start_timestamp >= '{day}T00:00:00' AND "
                f"trip_start_timestamp < '{next_day}T00:00:00'"
            ),
            "$order": "trip_start_timestamp ASC, trip_id ASC",
            "$limit": page_size,
            "$offset": offset,
        })

        with urlopen(f"{api_url}?{query}", timeout=120) as response:
            csv_bytes = response.read()

        reader = csv.DictReader(
            StringIO(csv_bytes.decode("utf-8-sig"), newline="")
        )
        if "trip_id" not in (reader.fieldnames or []):
            raise ValueError(f"En-tête CSV inattendu pour le {day}, offset {offset}")

        row_count = sum(1 for _ in reader)

        if row_count:
            key = f"bronze/full-day/trip_date={day}/page-{offset:09d}.csv"
            s3.put_object(
                Bucket=bucket, Key=key, Body=csv_bytes, ContentType="text/csv"
            )
            daily_total += row_count
            print(f"{day} | offset {offset} | {row_count} trajets enregistrés")

        if row_count < page_size:
            break

        offset += page_size

    print(f"Total pour le {day} : {daily_total} trajets")
    grand_total += daily_total
    day = next_day

print(f"Total sur la période : {grand_total} trajets")