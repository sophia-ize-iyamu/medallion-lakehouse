"""Tuning benchmark: the same query before and after 1 change, for 4 changes.

Each query runs once untimed, then 3 timed runs, and the median is kept. Files read and join operators come
from Spark's own SQL metrics, through the local Spark UI's REST API. Both sides must return the same rows."""
import hashlib
import json
import re
import statistics
import time
import urllib.request

SOURCE, ZONES = "silver.trips", "silver.zones"
SMALL, COMPACT = "bench.trips_small_files", "bench.trips_compacted"
BY_DATE, ZORDERED = "bench.trips_by_date", "bench.trips_zordered"
SMALL_FILES = 400                    # an ingest written as many small appends
MAX_FILE_BYTES = 16 * 1024 * 1024    # OPTIMIZE target, scaled to 1 month on a 4-core laptop
ZONE_ID = 132                        # JFK Airport
NO_BROADCAST = {"spark.sql.autoBroadcastJoinThreshold": "-1",
                "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1"}
DEFAULT_BROADCAST = {"spark.sql.autoBroadcastJoinThreshold": "10485760",
                     "spark.sql.adaptive.autoBroadcastJoinThreshold": None}


def queries(month):
    day = f"{month}-17"
    return {
        "full_month_by_day": "SELECT pickup_date, COUNT(*) AS trips, SUM(total_amount) AS revenue FROM {t} "
                             "GROUP BY pickup_date",
        "one_day_by_zone": "SELECT pu_location_id, COUNT(*) AS trips, SUM(fare_amount) AS fares, "
                           "SUM(tip_amount) AS tips, SUM(total_amount) AS revenue, AVG(trip_minutes) AS minutes "
                           f"FROM {{t}} WHERE pickup_date = DATE '{day}' GROUP BY pu_location_id",
        "one_zone_by_day": "SELECT pickup_date, COUNT(*) AS trips, SUM(fare_amount) AS fares, "
                           "SUM(tip_amount) AS tips, SUM(total_amount) AS revenue, AVG(trip_minutes) AS minutes "
                           f"FROM {{t}} WHERE pu_location_id = {ZONE_ID} GROUP BY pickup_date",
        "borough_flows": "SELECT pz.borough AS pu_borough, dz.borough AS do_borough, COUNT(*) AS trips, "
                         "SUM(f.total_amount) AS revenue FROM {t} f "
                         "JOIN {z} pz ON f.pu_location_id = pz.location_id "
                         "JOIN {z} dz ON f.do_location_id = dz.location_id GROUP BY pz.borough, dz.borough",
    }


EXPERIMENTS = [
    {"technique": "OPTIMIZE compaction", "query": "full_month_by_day", "before": SMALL, "after": COMPACT},
    {"technique": "Partitioning by pickup_date", "query": "one_day_by_zone", "before": COMPACT, "after": BY_DATE},
    {"technique": "Z-ORDER by pu_location_id", "query": "one_zone_by_day", "before": COMPACT, "after": ZORDERED},
    {"technique": "Broadcast join", "query": "borough_flows", "before": COMPACT, "after": COMPACT,
     "conf_before": NO_BROADCAST, "conf_after": DEFAULT_BROADCAST},
]


def build_layouts(spark, store):
    spark.conf.set("spark.databricks.delta.optimize.maxFileSize", str(MAX_FILE_BYTES))
    src = store.read(SOURCE)
    small = src.repartition(SMALL_FILES)
    for name in (SMALL, COMPACT, ZORDERED):
        store.write(small, name)
    store.write(src, BY_DATE, partition_by=["pickup_date"])
    before = {n: store.detail(n) for n in (COMPACT, BY_DATE, ZORDERED)}
    store.delta(COMPACT).optimize().executeCompaction()
    store.delta(BY_DATE).optimize().executeCompaction()
    store.delta(ZORDERED).optimize().executeZOrderBy("pu_location_id")
    return {"written": before, "final": {n: store.detail(n) for n in (SMALL, COMPACT, BY_DATE, ZORDERED)}}


def _first_number(value):
    text = value.split("\n")[-1] if "\n" in value else value
    m = re.search(r"[\d,]+(\.\d+)?", text)
    return float(m.group(0).replace(",", "")) if m else 0.0


def _bytes(value):
    text = value.split("\n")[-1] if "\n" in value else value
    m = re.search(r"([\d,.]+)\s*(B|KiB|MiB|GiB|TiB)", text)
    if not m:
        return 0
    scale = {"B": 1, "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3, "TiB": 1024 ** 4}[m.group(2)]
    return int(float(m.group(1).replace(",", "")) * scale)


def plan_metrics(nodes):
    files = size = 0
    joins = set()
    for node in nodes:
        name = node.get("nodeName", "")
        if name.endswith("Join"):
            joins.add(name)
        for m in node.get("metrics", []):
            if m["name"] == "number of files read":
                files += int(_first_number(m["value"]))
            elif m["name"] == "size of files read":
                size += _bytes(m["value"])
    return {"files_read": files, "bytes_read": size, "joins": sorted(joins)}


def last_query_metrics(spark):
    """Scan and join metrics of the last SQL execution, from the local Spark UI."""
    sc = spark.sparkContext
    if not sc.uiWebUrl:
        return {}
    base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/sql"
    try:
        with urllib.request.urlopen(f"{base}?details=false&offset=0&length=1000000", timeout=30) as r:
            # Delta's file filtering runs as its own executions, described "Delta: ..."; skip those
            last = max(e["id"] for e in json.load(r) if not str(e.get("description", "")).startswith("Delta:"))
        with urllib.request.urlopen(f"{base}/{last}?details=true&planDescription=false", timeout=30) as r:
            return plan_metrics(json.load(r).get("nodes", []))
    except (OSError, ValueError):
        return {}


def digest(rows):
    def norm(v):
        return f"{v:.6f}" if isinstance(v, float) else str(v)
    lines = sorted("|".join(norm(v) for v in r) for r in rows)
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()[:16]


def set_conf(spark, conf):
    for k, v in (conf or {}).items():
        if v is None:
            spark.conf.unset(k)
        else:
            spark.conf.set(k, v)


def measure(spark, sql, runs=3, conf=None):
    set_conf(spark, conf)
    try:
        spark.sql(sql).collect()
        times, rows = [], []
        for _ in range(runs):
            t0 = time.perf_counter()
            rows = spark.sql(sql).collect()
            times.append(time.perf_counter() - t0)
        metrics = last_query_metrics(spark)
    finally:
        set_conf(spark, DEFAULT_BROADCAST)
    return {"runs_s": [round(t, 3) for t in times], "median_s": round(statistics.median(times), 3),
            "rows": len(rows), "digest": digest(rows), **metrics}


def run_benchmark(spark, store, month, runs=3):
    layouts = build_layouts(spark, store)
    q = queries(month)
    zones = store.sql_ref(ZONES)
    out = []
    for e in EXPERIMENTS:
        side = {}
        for s in ("before", "after"):
            sql = q[e["query"]].format(t=store.sql_ref(e[s]), z=zones)
            side[s] = measure(spark, sql, runs, e.get(f"conf_{s}"))
            side[s]["table"] = e[s]
            side[s]["layout"] = layouts["final"][e[s]]
        b, a = side["before"], side["after"]
        out.append({"technique": e["technique"], "query": e["query"],
                    "sql": q[e["query"]].format(t="{table}", z=ZONES), "before": b, "after": a,
                    "same_result": b["digest"] == a["digest"],
                    "speedup": round(b["median_s"] / a["median_s"], 2) if a["median_s"] else None})
    return {"runs": runs, "small_files": SMALL_FILES, "max_file_bytes": MAX_FILE_BYTES, "zone_id": ZONE_ID,
            "layouts": layouts, "experiments": out}
