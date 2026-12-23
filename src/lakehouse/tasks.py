"""Task entry points. The Databricks job (through src/run_task.py) and the local runner call the same functions.
Each task writes its measurements to 1 JSON file in the results folder, with table names and no storage paths."""
import hashlib
import json
import os
from dataclasses import dataclass

from pyspark.sql import functions as F

from . import bronze, gold, history, lineage, profiling, silver, tuning


@dataclass
class Context:
    spark: object
    store: object
    source_dir: str
    results_dir: str
    manifest_path: str
    month: str
    run_id: str


def write_json(ctx, name, obj):
    os.makedirs(ctx.results_dir, exist_ok=True)
    with open(os.path.join(ctx.results_dir, name), "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, default=str)
        f.write("\n")


def sha256_file(path, chunk=1 << 20):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(chunk), b""):
            h.update(block)
    return h.hexdigest()


def manifest_files(ctx):
    with open(ctx.manifest_path, encoding="utf-8") as f:
        return {e["role"]: e for e in json.load(f)["files"]}


def source(ctx, role):
    e = manifest_files(ctx)[role]
    return os.path.join(ctx.source_dir, e["name"]), e["sha256"]


def verify_sources(ctx):
    out = []
    for role, e in manifest_files(ctx).items():
        path = os.path.join(ctx.source_dir, e["name"])
        digest = sha256_file(path)
        out.append({"role": role, "name": e["name"], "bytes": os.path.getsize(path), "sha256": digest,
                    "matches_manifest": digest == e["sha256"]})
        if digest != e["sha256"]:
            raise ValueError(f"{e['name']}: SHA-256 doesn't match the manifest")
    write_json(ctx, "source_check.json", {"files": out})


def bronze_ingest(ctx):
    trips_path, trips_sha = source(ctx, "trips")
    zones_path, zones_sha = source(ctx, "zones")
    trips = bronze.ingest_trips(ctx.spark, ctx.store, trips_path, trips_sha, ctx.run_id)
    zones = bronze.ingest_zones(ctx.spark, ctx.store, zones_path, zones_sha, ctx.run_id)
    write_json(ctx, "bronze.json", {"trips": trips, "zones": zones,
                                    "rows": {t: ctx.store.read(t).count() for t in (bronze.TRIPS, bronze.ZONES)}})


def profile_bronze(ctx):
    df = ctx.store.read(bronze.TRIPS)
    columns = [c for c in df.columns if not c.startswith("_")]
    write_json(ctx, "profile.json", profiling.profile_trips(df, ctx.month, columns))


def silver_trips(ctx):
    zones = silver.build_zones(ctx.spark, ctx.store)
    trips = silver.build_trips(ctx.spark, ctx.store, ctx.month, ctx.run_id)
    write_json(ctx, "silver.json", {"trips": trips, "zones": zones})


def gold_star(ctx):
    write_json(ctx, "gold.json", gold.build_gold(ctx.spark, ctx.store))


TABLES = [bronze.TRIPS, bronze.ZONES, silver.TRIPS, silver.QUARANTINE, silver.ZONES, gold.FACT, gold.DIM_ZONE,
          gold.DIM_DATE, gold.DIM_PAYMENT, gold.DIM_VENDOR, gold.DIM_RATE] + list(gold.AGGREGATES)


def lineage_check(store, lin):
    """Compares the lineage outputs with the columns each Delta table has."""
    declared = {}
    for e in lin["edges"]:
        table, col = e["output"].rsplit(".", 1)
        declared.setdefault(table, set()).add(col)
    out = {}
    for table, cols in declared.items():
        actual = set(store.read(table).columns)
        out[table] = {"columns": len(actual), "missing_from_lineage": sorted(actual - cols),
                      "not_in_table": sorted(cols - actual)}
    return out


def lineage_history(ctx):
    lin = lineage.build_lineage()
    lin["check"] = lineage_check(ctx.store, lin)
    write_json(ctx, "lineage.json", lin)
    write_json(ctx, "history.json", history.all_history(ctx.store, TABLES))
    write_json(ctx, "examples.json", examples(ctx))


def _raw_row(ctx, trip_id):
    raw = ctx.store.read(bronze.TRIPS).selectExpr("*", f"{silver.TRIP_ID} AS _trip_id")
    r = raw.where(F.col("_trip_id") == trip_id).drop("_trip_id", "_ingest_ts", "_source_sha256").first()
    return r.asDict() if r else None


def examples(ctx):
    """1 conformed trip followed from bronze to its gold cell, and 1 reversal pair, for the README drawing."""
    s, day = ctx.store, f"{ctx.month}-17"
    t = s.read(silver.TRIPS).where(F.col("pickup_date") == F.lit(day).cast("date"))
    pick = (t.where("surcharges_in_extra AND NOT is_reversed AND size(dq_warnings) = 0 AND pu_location_id = 132")
            .orderBy("pickup_ts").first())
    a = pick.asDict()
    date_key = int(day.replace("-", ""))
    cell = (s.read("gold.agg_daily_zone_revenue")
            .where((F.col("date_key") == date_key) & (F.col("pu_zone_key") == a["pu_location_id"])).first())
    q = s.read(silver.QUARANTINE).where(F.array_contains("failed_rules", "amounts_not_negative"))
    neg = q.where(F.col("pickup_date") == F.lit(day).cast("date")).orderBy("pickup_ts").first()
    keys = silver.REVERSAL_KEYS
    neg_key = (s.read(silver.QUARANTINE).where(F.col("trip_id") == neg["trip_id"])
               .select(*keys, (-F.col("total_amount")).cast("decimal(10,2)").alias("total_amount")))
    twin = t.join(neg_key, on=keys + ["total_amount"], how="left_semi").first()
    return {"day": day, "conformed": {"bronze": _raw_row(ctx, a["trip_id"]), "silver": a,
                                      "gold_cell": cell.asDict() if cell else None},
            "reversal": {"bronze_negative": _raw_row(ctx, neg["trip_id"]), "quarantine": neg.asDict(),
                         "silver_twin": twin.asDict() if twin else None}}


def tuning_benchmark(ctx):
    write_json(ctx, "tuning.json", tuning.run_benchmark(ctx.spark, ctx.store, ctx.month))


TASKS = {f.__name__: f for f in (verify_sources, bronze_ingest, profile_bronze, silver_trips, gold_star,
                                 lineage_history, tuning_benchmark)}
