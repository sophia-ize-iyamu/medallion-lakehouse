"""Runs the whole job locally through the task graph runner.
Usage: python src/run_pipeline.py --lake DIR --source DIR [--results results] [--month 2024-01]"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from lakehouse.runner import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
