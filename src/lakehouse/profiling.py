"""Profile of the bronze trips: nulls, ranges, distinct counts and anomaly counts by vendor, plus the evidence
for 3 root causes found in the data."""
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType

from .silver import PARTS, SURCHARGES, _sum, money, month_bounds

FLEX_NULL_COLUMNS = ["passenger_count", "RatecodeID", "store_and_fwd_flag", "congestion_surcharge", "Airport_fee"]
FULL_SUM_MISMATCH = f"{money('total_amount')} <> {_sum(PARTS + SURCHARGES)}"
PARTS_ONLY_MATCH = f"{money('total_amount')} = {_sum(PARTS)}"
TWIN_KEYS = ["VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID"]


def anomalies(month):
    start, end = month_bounds(month)
    return [
        ("pickup_outside_month", f"tpep_pickup_datetime < TIMESTAMP_NTZ '{start}' OR "
                                 f"tpep_pickup_datetime >= TIMESTAMP_NTZ '{end}'"),
        ("dropoff_before_pickup", "tpep_dropoff_datetime < tpep_pickup_datetime"),
        ("zero_duration", "tpep_dropoff_datetime = tpep_pickup_datetime"),
        ("duration_over_24h", "TIMESTAMPDIFF(SECOND, tpep_pickup_datetime, tpep_dropoff_datetime) > 86400"),
        ("negative_total", "total_amount < 0"),
        ("zero_distance", "trip_distance = 0"),
        ("distance_over_200mi", "trip_distance > 200"),
        ("passenger_count_zero", "passenger_count = 0"),
        ("passenger_count_null", "passenger_count IS NULL"),
        ("zone_264_or_265", "PULocationID > 263 OR DOLocationID > 263"),
        ("total_not_sum_of_parts", FULL_SUM_MISMATCH),
    ]


def column_profile(df, columns):
    n = df.count()
    nulls = df.agg(*[F.sum(F.col(c).isNull().cast("long")).alias(c) for c in columns]).first()
    ranges = df.agg(*[F.min(c).alias(f"min_{c}") for c in columns],
                    *[F.max(c).alias(f"max_{c}") for c in columns]).first()
    numeric = [f.name for f in df.schema.fields if f.name in columns and isinstance(f.dataType, NumericType)]
    pct = df.agg(*[F.percentile_approx(c, [0.01, 0.5, 0.99], 10000).alias(c) for c in numeric]).first() \
        if numeric else {}
    out = []
    for c in columns:
        entry = {"column": c, "type": df.schema[c].dataType.simpleString(), "nulls": int(nulls[c] or 0),
                 "null_pct": round(100.0 * (nulls[c] or 0) / n, 2) if n else 0.0,
                 "distinct": df.select(c).distinct().count(),
                 "min": _plain(ranges[f"min_{c}"]), "max": _plain(ranges[f"max_{c}"])}
        if c in numeric:
            entry["p01"], entry["p50"], entry["p99"] = (_plain(v) for v in pct[c])
        out.append(entry)
    return n, out


def _plain(v):
    if v is None or isinstance(v, (int, float, str, bool)):
        return v
    return str(v)


def anomaly_counts(df, month):
    checks = anomalies(month)
    rows = df.groupBy("VendorID").agg(F.count(F.lit(1)).alias("rows"),
                                      *[F.sum(F.coalesce(F.expr(p), F.lit(False)).cast("long")).alias(name)
                                        for name, p in checks]).collect()
    out = []
    for name, pred in checks:
        by_vendor = {str(r["VendorID"]): int(r[name] or 0) for r in rows}
        out.append({"anomaly": name, "predicate": pred, "rows": sum(by_vendor.values()), "by_vendor": by_vendor})
    return {"rows_by_vendor": {str(r["VendorID"]): int(r["rows"]) for r in rows}, "anomalies": out}


def flex_fare_evidence(df):
    all_null = " AND ".join(f"{c} IS NULL" for c in FLEX_NULL_COLUMNS)
    any_set = " OR ".join(f"{c} IS NOT NULL" for c in FLEX_NULL_COLUMNS)
    r = df.agg(
        F.sum(F.expr("passenger_count IS NULL").cast("long")).alias("null_passenger_count"),
        F.sum(F.expr("passenger_count IS NULL AND payment_type = 0").cast("long")).alias("null_and_flex"),
        F.sum(F.expr(all_null).cast("long")).alias("all_5_null"),
        F.sum(F.expr("payment_type = 0").cast("long")).alias("flex_rows"),
        F.sum(F.expr(f"payment_type = 0 AND ({any_set})").cast("long")).alias("flex_with_any_set"),
        F.sum(F.expr(f"payment_type = 0 AND {money('total_amount')} - {_sum(PARTS)} = 2.50")
              .cast("long")).alias("flex_total_has_2_50"),
    ).first()
    return {k: int(r[k] or 0) for k in r.asDict()} | {"columns": FLEX_NULL_COLUMNS}


def surcharge_evidence(df):
    rows = df.groupBy("VendorID").agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum(F.expr(FULL_SUM_MISMATCH).cast("long")).alias("full_sum_mismatch"),
        F.sum(F.expr(f"NOT ({FULL_SUM_MISMATCH})").cast("long")).alias("full_sum_match"),
        F.sum(F.expr(PARTS_ONLY_MATCH).cast("long")).alias("parts_only_match"),
        F.sum(F.expr(f"{FULL_SUM_MISMATCH} AND {PARTS_ONLY_MATCH}").cast("long")).alias("surcharges_in_extra"),
    ).orderBy("VendorID").collect()
    return [{k: int(v or 0) for k, v in r.asDict().items()} for r in rows]


def reversal_evidence(df):
    neg = df.where("total_amount < 0")
    pos = df.where("total_amount > 0").select(*TWIN_KEYS, (-F.col("total_amount")).alias("total_amount"))
    twins = neg.join(pos.distinct(), on=TWIN_KEYS + ["total_amount"], how="left_semi")
    by_vendor = {str(r["VendorID"]): int(r["count"]) for r in neg.groupBy("VendorID").count().collect()}
    by_payment = {str(r["payment_type"]): int(r["count"]) for r in neg.groupBy("payment_type").count().collect()}
    return {"negative_rows": neg.count(), "with_positive_twin": twins.count(), "by_vendor": by_vendor,
            "by_payment_type": by_payment}


def outside_month_evidence(df, month):
    start, end = month_bounds(month)
    pred = (f"tpep_pickup_datetime < TIMESTAMP_NTZ '{start}' OR "
            f"tpep_pickup_datetime >= TIMESTAMP_NTZ '{end}'")
    rows = (df.where(pred).groupBy("VendorID").agg(F.count(F.lit(1)).alias("rows"),
                                                    F.min("tpep_pickup_datetime").alias("earliest"),
                                                    F.max("tpep_pickup_datetime").alias("latest")).collect())
    return [{"vendor": int(r["VendorID"]), "rows": int(r["rows"]), "earliest": str(r["earliest"]),
             "latest": str(r["latest"])} for r in rows]


def profile_trips(df, month, columns):
    n, cols = column_profile(df, columns)
    return {"rows": n, "columns": cols, **anomaly_counts(df, month),
            "root_causes": {"flex_fare_nulls": flex_fare_evidence(df),
                            "surcharges_in_extra": surcharge_evidence(df),
                            "reversal_rows": reversal_evidence(df),
                            "pickup_outside_month": outside_month_evidence(df, month)}}
