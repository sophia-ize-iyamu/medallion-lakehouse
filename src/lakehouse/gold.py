"""Gold: a star schema with 1 trip fact, 5 dimensions and 3 business aggregates.

Columns are SQL expressions listed in the specs below. The same specs drive the build and the column lineage.
The aggregates leave out trips that a later negative row reversed, and they count those trips in their own
column of the fact."""
from pyspark.sql import functions as F

SILVER_TRIPS, SILVER_ZONES = "silver.trips", "silver.zones"
FACT, DIM_ZONE, DIM_DATE = "gold.fact_trip", "gold.dim_zone", "gold.dim_date"
DIM_PAYMENT, DIM_VENDOR, DIM_RATE = "gold.dim_payment_type", "gold.dim_vendor", "gold.dim_rate_code"

# From the TLC yellow taxi data dictionary (November 5, 2026)
PAYMENT_TYPES = {0: "Flex Fare trip", 1: "Credit card", 2: "Cash", 3: "No charge", 4: "Dispute", 5: "Unknown",
                 6: "Voided trip"}
VENDORS = {1: "Creative Mobile Technologies", 2: "Curb Mobility", 6: "Myle Technologies", 7: "Helix"}
RATE_CODES = {1: "Standard rate", 2: "JFK", 3: "Newark", 4: "Nassau or Westchester", 5: "Negotiated fare",
              6: "Group ride", 99: "Null or unknown"}
STATIC_DIMS = {DIM_PAYMENT: ("payment_type_key", "payment_type", PAYMENT_TYPES),
               DIM_VENDOR: ("vendor_key", "vendor_name", VENDORS),
               DIM_RATE: ("rate_code_key", "rate_code", RATE_CODES)}

FACT_COLUMNS = [
    ("trip_id", "trip_id"),
    ("date_key", "CAST(date_format(pickup_date, 'yyyyMMdd') AS INT)"),
    ("pickup_hour", "pickup_hour"),
    ("pu_zone_key", "pu_location_id"),
    ("do_zone_key", "do_location_id"),
    ("vendor_key", "vendor_id"),
    ("payment_type_key", "payment_type"),
    ("rate_code_key", "COALESCE(rate_code_id, 99)"),
    ("passenger_count", "passenger_count"),
    ("trip_distance_mi", "trip_distance_mi"),
    ("trip_minutes", "trip_minutes"),
    ("fare_amount", "fare_amount"),
    ("tip_amount", "tip_amount"),
    ("tolls_amount", "tolls_amount"),
    ("total_amount", "total_amount"),
    ("is_flex_fare", "is_flex_fare"),
    ("is_reversed", "is_reversed"),
]
ZONE_DIM_COLUMNS = [("zone_key", "location_id"), ("borough", "borough"), ("zone", "zone"),
                    ("service_zone", "service_zone")]
DATE_DIM_COLUMNS = [
    ("date_key", "date_key"),
    ("date", "to_date(CAST(date_key AS STRING), 'yyyyMMdd')"),
    ("day_of_week", "((dayofweek(to_date(CAST(date_key AS STRING), 'yyyyMMdd')) + 5) % 7) + 1"),
    ("day_name", "date_format(to_date(CAST(date_key AS STRING), 'yyyyMMdd'), 'EEEE')"),
    ("is_weekend", "((dayofweek(to_date(CAST(date_key AS STRING), 'yyyyMMdd')) + 5) % 7) + 1 >= 6"),
]

AGGREGATES = {
    "gold.agg_daily_zone_revenue": {
        "inputs": {"f": FACT, "z": DIM_ZONE},
        "joins": [("z", "f.pu_zone_key = z.zone_key")],
        "filter": "NOT f.is_reversed",
        "group_by": [("date_key", "f.date_key"), ("pu_zone_key", "f.pu_zone_key"), ("borough", "z.borough"),
                     ("zone", "z.zone")],
        "measures": [("trips", "COUNT(f.trip_id)"), ("revenue", "SUM(f.total_amount)"),
                     ("avg_fare", "ROUND(AVG(f.fare_amount), 2)"),
                     ("avg_distance_mi", "ROUND(AVG(f.trip_distance_mi), 2)"),
                     ("card_tip_rate", "ROUND(try_divide(SUM(CASE WHEN f.payment_type_key = 1 THEN f.tip_amount "
                                       "END), SUM(CASE WHEN f.payment_type_key = 1 THEN f.fare_amount END)), 4)")],
    },
    "gold.agg_hourly_demand": {
        "inputs": {"f": FACT, "d": DIM_DATE},
        "joins": [("d", "f.date_key = d.date_key")],
        "filter": "NOT f.is_reversed",
        "group_by": [("day_of_week", "d.day_of_week"), ("day_name", "d.day_name"),
                     ("pickup_hour", "f.pickup_hour")],
        "measures": [("trips", "COUNT(f.trip_id)"), ("avg_minutes", "ROUND(AVG(f.trip_minutes), 2)"),
                     ("avg_mph", "ROUND(try_divide(SUM(f.trip_distance_mi), SUM(f.trip_minutes) / 60), 2)")],
    },
    "gold.agg_borough_flows": {
        "inputs": {"f": FACT, "pz": DIM_ZONE, "dz": DIM_ZONE},
        "joins": [("pz", "f.pu_zone_key = pz.zone_key"), ("dz", "f.do_zone_key = dz.zone_key")],
        "filter": "NOT f.is_reversed",
        "group_by": [("pu_borough", "pz.borough"), ("do_borough", "dz.borough")],
        "measures": [("trips", "COUNT(f.trip_id)"), ("revenue", "SUM(f.total_amount)"),
                     ("avg_fare", "ROUND(AVG(f.fare_amount), 2)"),
                     ("avg_minutes", "ROUND(AVG(f.trip_minutes), 2)")],
    },
}


def static_dim(spark, key, label, values):
    rows = [(int(k), v) for k, v in sorted(values.items())]
    return spark.createDataFrame(rows, f"{key} INT, {label} STRING").coalesce(1)


def build_fact(store):
    fact = store.read(SILVER_TRIPS).selectExpr(*[f"{e} AS {n}" for n, e in FACT_COLUMNS])
    store.write(fact, FACT)


def build_dims(spark, store):
    store.write(store.read(SILVER_ZONES).selectExpr(*[f"{e} AS {n}" for n, e in ZONE_DIM_COLUMNS]), DIM_ZONE)
    dates = store.read(FACT).select("date_key").distinct()
    store.write(dates.selectExpr(*[f"{e} AS {n}" for n, e in DATE_DIM_COLUMNS]), DIM_DATE)
    for name, (key, label, values) in STATIC_DIMS.items():
        store.write(static_dim(spark, key, label, values), name)


def aggregate_frame(store, spec, broadcast_dims=True):
    frames = {a: store.read(t).alias(a) for a, t in spec["inputs"].items()}
    df = frames["f"]
    for alias, cond in spec["joins"]:
        right = F.broadcast(frames[alias]) if broadcast_dims else frames[alias]
        df = df.join(right, F.expr(cond), "left")
    df = df.where(spec["filter"])
    return (df.groupBy(*[F.expr(e).alias(n) for n, e in spec["group_by"]])
            .agg(*[F.expr(e).alias(n) for n, e in spec["measures"]]))


def build_aggregates(store):
    for name, spec in AGGREGATES.items():
        store.write(aggregate_frame(store, spec), name)


def build_gold(spark, store):
    build_fact(store)
    build_dims(spark, store)
    build_aggregates(store)
    fact = store.read(FACT)
    counts = {t: store.read(t).count() for t in [FACT, DIM_ZONE, DIM_DATE, DIM_PAYMENT, DIM_VENDOR, DIM_RATE]
              + list(AGGREGATES)}
    kept = fact.where("NOT is_reversed").agg(F.count(F.lit(1)).alias("n"), F.sum("total_amount").alias("rev")).first()
    checks = {}
    for name in AGGREGATES:
        a = store.read(name).agg(F.sum("trips").alias("n")).first()["n"]
        checks[name] = {"trips": int(a), "fact_trips_kept": int(kept["n"]), "equal": int(a) == int(kept["n"])}
    orphans = (fact.join(store.read(DIM_ZONE), fact.pu_zone_key == F.col("zone_key"), "left_anti").count()
               + fact.join(store.read(DIM_ZONE), fact.do_zone_key == F.col("zone_key"), "left_anti").count())
    return {"rows": counts, "fact_trips_kept": int(kept["n"]), "fact_revenue_kept": float(kept["rev"]),
            "reversed_trips": counts[FACT] - int(kept["n"]), "aggregate_checks": checks,
            "zone_key_orphans": orphans}
