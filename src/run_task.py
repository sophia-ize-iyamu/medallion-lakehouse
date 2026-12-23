"""Runs 1 task of the job. This is the spark_python_task entry point in the Databricks job, and it also runs
locally: python src/run_task.py --task silver_trips --lake DIR --source DIR"""
import argparse
import datetime
import os
import sys

try:
    HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:
    HERE = os.path.dirname(os.path.abspath(sys.argv[0]))
sys.path.insert(0, HERE)

from lakehouse.spark import get_spark  # noqa: E402
from lakehouse.store import TableStore  # noqa: E402
from lakehouse.tasks import TASKS, Context  # noqa: E402


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--task", required=True, choices=sorted(TASKS))
    ap.add_argument("--catalog", help="Unity Catalog catalog; each layer is a schema in it")
    ap.add_argument("--lake", help="folder for path-based Delta tables, used when no catalog is given")
    ap.add_argument("--source", required=True)
    ap.add_argument("--results", required=True)
    ap.add_argument("--month", default="2024-01")
    ap.add_argument("--run-id", default="run-" + datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    args = ap.parse_args(argv)
    spark = get_spark()
    store = TableStore(spark, root=args.lake, catalog=args.catalog)
    manifest = os.path.join(os.path.dirname(HERE), "data", "manifest.json")
    TASKS[args.task](Context(spark, store, args.source, args.results, manifest, args.month, args.run_id))


if __name__ == "__main__":
    main()
