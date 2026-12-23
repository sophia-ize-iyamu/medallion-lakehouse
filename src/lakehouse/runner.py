"""Local runner for the Databricks job's task graph.

It reads the job from resources/medallion_job.yml, orders the tasks by depends_on and runs each one in 1 local
Spark session. As in a Workflows run, a failed task stops the tasks downstream of it, and the other tasks go on.
Usage: python -m lakehouse.runner --lake DIR --source DIR [--results results] [--month 2024-01]"""
import argparse
import datetime
import json
import os
import time
import traceback

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
JOB_FILE = os.path.join(ROOT, "resources", "medallion_job.yml")
JOB_KEY = "medallion_lakehouse"


def load_job(path=JOB_FILE, key=JOB_KEY):
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)["resources"]["jobs"][key]


def task_name(task):
    params = task["spark_python_task"]["parameters"]
    return params[params.index("--task") + 1]


def task_graph(job):
    """task_key to (task name, upstream task keys), in file order."""
    return {t["task_key"]: (task_name(t), [d["task_key"] for d in t.get("depends_on", [])]) for t in job["tasks"]}


def topo_order(graph):
    for key, (_, deps) in graph.items():
        for d in deps:
            if d not in graph:
                raise ValueError(f"{key} depends on unknown task {d}")
    done, order = set(), []
    while len(order) < len(graph):
        ready = [k for k, (_, deps) in graph.items() if k not in done and all(d in done for d in deps)]
        if not ready:
            raise ValueError("the task graph has a cycle: " + ", ".join(k for k in graph if k not in done))
        for k in ready:
            done.add(k)
            order.append(k)
    return order


def run_graph(graph, funcs, ctx, log=print):
    status, records = {}, []
    t_start = time.perf_counter()
    for key in topo_order(graph):
        name, deps = graph[key]
        rec = {"task_key": key, "task": name, "depends_on": deps}
        if any(status[d] != "SUCCESS" for d in deps):
            status[key] = rec["status"] = "UPSTREAM_FAILED"
            records.append(rec)
            log(f"{key}: skipped, an upstream task failed")
            continue
        t0 = time.perf_counter()
        rec["start_offset_s"] = round(t0 - t_start, 2)
        try:
            funcs[name](ctx)
            status[key] = rec["status"] = "SUCCESS"
        except Exception as e:
            status[key] = rec["status"] = "FAILED"
            rec["error"] = f"{type(e).__name__}: {e}"[:500]
            log(traceback.format_exc())
        rec["seconds"] = round(time.perf_counter() - t0, 2)
        log(f"{key}: {rec['status']} in {rec['seconds']} s")
        records.append(rec)
    return records


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--lake", required=True, help="folder for the Delta tables")
    ap.add_argument("--source", required=True, help="folder with the downloaded source files")
    ap.add_argument("--results", default=os.path.join(ROOT, "results"))
    ap.add_argument("--month", default="2024-01")
    ap.add_argument("--only", nargs="*", help="run these task keys and skip the others")
    args = ap.parse_args(argv)

    from .spark import get_spark
    from .store import TableStore
    from .tasks import TASKS, Context, write_json

    spark = get_spark()
    run_id = "local-" + datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    ctx = Context(spark, TableStore(spark, root=args.lake), args.source, args.results,
                  os.path.join(ROOT, "data", "manifest.json"), args.month, run_id)
    graph = task_graph(load_job())
    if args.only:
        graph = {k: (n, [d for d in deps if d in args.only]) for k, (n, deps) in graph.items() if k in args.only}
    records = run_graph(graph, TASKS, ctx)
    if not args.only:
        write_json(ctx, "run_log.json", {"run_id": run_id, "spark_version": spark.version,
                                         "tasks": records})
    spark.stop()
    return 0 if all(r["status"] == "SUCCESS" for r in records) else 1


if __name__ == "__main__":
    raise SystemExit(main())
