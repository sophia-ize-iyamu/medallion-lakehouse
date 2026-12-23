"""Writes workflows/medallion_job.json, the Jobs API 2.1 form of the bundle's job, with the bundle variables set to
their defaults and the dev target. Usage: python src/export_job.py"""
import json
import os
import re

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WORKSPACE_FILES = "/Workspace/Shared/medallion-lakehouse/files"
OUT = os.path.join(ROOT, "workflows", "medallion_job.json")


def variables():
    with open(os.path.join(ROOT, "databricks.yml"), encoding="utf-8") as f:
        bundle = yaml.safe_load(f)
    out = {f"var.{k}": str(v["default"]) for k, v in bundle["variables"].items()}
    out["bundle.target"] = "dev"
    out["bundle.name"] = bundle["bundle"]["name"]
    return out


def resolve(obj, values):
    if isinstance(obj, dict):
        return {k: resolve(v, values) for k, v in obj.items()}
    if isinstance(obj, list):
        return [resolve(v, values) for v in obj]
    if isinstance(obj, str):
        obj = re.sub(r"\$\{([\w.]+)\}", lambda m: values[m.group(1)], obj)
        if obj.startswith("../"):
            obj = f"{WORKSPACE_FILES}/{obj[3:]}"
    return obj


def job_json():
    with open(os.path.join(ROOT, "resources", "medallion_job.yml"), encoding="utf-8") as f:
        job = yaml.safe_load(f)["resources"]["jobs"]["medallion_lakehouse"]
    return resolve(job, variables())


def main():
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(job_json(), f, indent=2)
        f.write("\n")
    print(f"wrote {os.path.relpath(OUT, ROOT)}")


if __name__ == "__main__":
    main()
