import subprocess
import sys
from pathlib import Path

from dagster import Definitions, In, Nothing, Out, job, op

PROJECT_DIR = Path(__file__).resolve().parent


def run_script(filename):
    subprocess.run(
        [sys.executable, "-u", str(PROJECT_DIR / filename)],
        cwd=PROJECT_DIR,
        check=True,
    )


@op(out=Out(Nothing))
def bronze():
    run_script("ingest_bronze.py")


@op(ins={"after_bronze": In(Nothing)}, out=Out(Nothing))
def silver():
    run_script("transform_silver.py")


@op(ins={"after_silver": In(Nothing)})
def gold():
    run_script("transform_gold.py")


@job
def chicago_taxi_pipeline():
    gold(silver(bronze()))


defs = Definitions(jobs=[chicago_taxi_pipeline])