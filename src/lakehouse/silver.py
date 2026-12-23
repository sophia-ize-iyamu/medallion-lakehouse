"""Silver: typed, deduplicated and conformed trips, checked by expectations, with a quarantine table.

Every silver column is 1 SQL expression over bronze columns, listed in TRIP_COLUMNS. The same list drives the
select and the column lineage, so the 2 can't drift apart."""
from pyspark.sql import functions as F

from .expectations import Rule, apply_expectations

BRONZE_TRIPS, BRONZE_ZONES = "bronze.trips_raw", "bronze.zones_raw"
TRIPS, QUARANTINE, ZONES = "silver.trips", "silver.trips_quarantine", "silver.zones"


def money(col):
    return f"CAST({col} AS DECIMAL(10,2))"


def _sum(cols):
    return "(" + " + ".join(f"COALESCE({money(c)}, 0)" for c in cols) + ")"


PARTS = ["fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge"]
SURCHARGES = ["congestion_surcharge", "Airport_fee"]
KEY_COLUMNS = ["VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count", "trip_distance",
               "RatecodeID", "store_and_fwd_flag", "PULocationID", "DOLocationID", "payment_type", "fare_amount",
               "extra", "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge", "total_amount",
               "congestion_surcharge", "Airport_fee"]
TRIP_ID = ("sha2(concat_ws('|', " + ", ".join(f"COALESCE(CAST({c} AS STRING), 'null')" for c in KEY_COLUMNS)
           + "), 256)")

# Some rows fold the congestion surcharge and airport fee into extra and also report them in their own columns.
# The total then equals the parts without those 2 columns. For those rows the 2 amounts come out of extra.
SURCHARGES_IN_EXTRA = (f"({money('total_amount')} = {_sum(PARTS)} AND "
                       f"{money('total_amount')} <> {_sum(PARTS + SURCHARGES)})")
EXTRA_CONFORMED = (f"CASE WHEN {SURCHARGES_IN_EXTRA} THEN CAST({money('extra')} - {_sum(SURCHARGES)} "
                   f"AS DECIMAL(10,2)) ELSE {money('extra')} END")

TRIP_COLUMNS = [
    ("trip_id", TRIP_ID),
    ("vendor_id", "CAST(VendorID AS INT)"),
    ("pickup_ts", "CAST(tpep_pickup_datetime AS TIMESTAMP_NTZ)"),
    ("dropoff_ts", "CAST(tpep_dropoff_datetime AS TIMESTAMP_NTZ)"),
    ("pickup_date", "CAST(tpep_pickup_datetime AS DATE)"),
    ("pickup_hour", "HOUR(tpep_pickup_datetime)"),
    ("trip_minutes", "ROUND(TIMESTAMPDIFF(SECOND, tpep_pickup_datetime, tpep_dropoff_datetime) / 60.0, 2)"),
    ("passenger_count", "CAST(passenger_count AS INT)"),
    ("trip_distance_mi", "CAST(trip_distance AS DOUBLE)"),
    ("rate_code_id", "CAST(RatecodeID AS INT)"),
    ("store_and_fwd", "CASE UPPER(TRIM(store_and_fwd_flag)) WHEN 'Y' THEN TRUE WHEN 'N' THEN FALSE END"),
    ("pu_location_id", "CAST(PULocationID AS INT)"),
    ("do_location_id", "CAST(DOLocationID AS INT)"),
    ("payment_type", "CAST(payment_type AS INT)"),
    ("is_flex_fare", "COALESCE(CAST(payment_type AS INT) = 0, FALSE)"),
    ("fare_amount", money("fare_amount")),
    ("extra_reported", money("extra")),
    ("extra", EXTRA_CONFORMED),
    ("surcharges_in_extra", f"COALESCE({SURCHARGES_IN_EXTRA}, FALSE)"),
    ("mta_tax", money("mta_tax")),
    ("tip_amount", money("tip_amount")),
    ("tolls_amount", money("tolls_amount")),
    ("improvement_surcharge", money("improvement_surcharge")),
    ("congestion_surcharge", money("congestion_surcharge")),
    ("airport_fee", money("Airport_fee")),
    ("total_amount", money("total_amount")),
    ("source_file", "_source_file"),
    ("batch_id", "_batch_id"),
]

ZONE_COLUMNS = [
    ("location_id", "CAST(LocationID AS INT)"),
    ("borough", "NULLIF(TRIM(Borough), 'N/A')"),
    ("zone", "NULLIF(TRIM(Zone), 'N/A')"),
    ("service_zone", "NULLIF(TRIM(service_zone), 'N/A')"),
]

REVERSAL_KEYS = ["vendor_id", "pickup_ts", "dropoff_ts", "pu_location_id", "do_location_id"]
CONFORMED_PARTS = ("fare_amount + extra + mta_tax + tip_amount + tolls_amount + improvement_surcharge"
                   " + COALESCE(congestion_surcharge, 0) + COALESCE(airport_fee, 0)")


def month_bounds(month):
    y, m = (int(x) for x in month.split("-"))
    y2, m2 = (y + 1, 1) if m == 12 else (y, m + 1)
    return f"{y:04d}-{m:02d}-01 00:00:00", f"{y2:04d}-{m2:02d}-01 00:00:00"


def trip_rules(month):
    start, end = month_bounds(month)
    return [
        Rule("timestamps_present", "pickup_ts IS NOT NULL AND dropoff_ts IS NOT NULL", "fail",
             "Both meter timestamps are present."),
        Rule("zone_ids_present", "pu_location_id IS NOT NULL AND do_location_id IS NOT NULL", "fail",
             "Both taxi zone ids are present."),
        Rule("pickup_in_month", f"pickup_ts >= TIMESTAMP_NTZ '{start}' AND pickup_ts < TIMESTAMP_NTZ '{end}'",
             "drop", "The pickup is in the month the file covers."),
        Rule("dropoff_after_pickup", "dropoff_ts > pickup_ts", "drop", "The trip has a positive duration."),
        Rule("duration_under_24h", "trip_minutes <= 1440", "drop", "The trip is 24 hours or shorter."),
        Rule("distance_0_to_200mi", "trip_distance_mi BETWEEN 0 AND 200", "drop",
             "The meter distance is 0 to 200 miles."),
        Rule("amounts_not_negative", "fare_amount >= 0 AND total_amount >= 0", "drop",
             "The fare and total are 0 or more."),
        Rule("vendor_known", "vendor_id IN (1, 2, 6, 7)", "expect", "The vendor code is in the dictionary."),
        Rule("passenger_count_present", "passenger_count IS NOT NULL", "expect", "The passenger count is set."),
        Rule("passenger_count_1_to_6", "passenger_count IS NULL OR passenger_count BETWEEN 1 AND 6", "expect",
             "A set passenger count is 1 to 6."),
        Rule("rate_code_known", "rate_code_id IS NULL OR rate_code_id IN (1, 2, 3, 4, 5, 6, 99)", "expect",
             "A set rate code is in the dictionary."),
        Rule("zones_mapped", "pu_location_id BETWEEN 1 AND 263 AND do_location_id BETWEEN 1 AND 263", "expect",
             "Both zones are mapped zones, not 264 or 265."),
        Rule("distance_positive", "trip_distance_mi > 0", "expect", "The meter distance is above 0."),
        Rule("total_equals_parts", f"total_amount = {CONFORMED_PARTS}", "expect",
             "The total equals the sum of its parts."),
    ]


def typed_trips(bronze):
    return bronze.selectExpr(*[f"{e} AS {n}" for n, e in TRIP_COLUMNS])


def reversal_keys(typed):
    """Negative-total rows as the positive amount they reverse, 1 row per key."""
    return (typed.where("total_amount < 0")
            .select(*REVERSAL_KEYS, (-F.col("total_amount")).cast("decimal(10,2)").alias("total_amount"))
            .distinct().withColumn("is_reversed", F.lit(True)))


def flag_reversed(df, reversals):
    keys = REVERSAL_KEYS + ["total_amount"]
    return (df.join(F.broadcast(reversals), on=keys, how="left")
            .withColumn("is_reversed", F.coalesce(F.col("is_reversed"), F.lit(False))))


def merge_new(store, name, df, key="trip_id"):
    """Insert rows whose key isn't in the table yet, so a rerun on the same data writes nothing."""
    if not store.exists(name):
        store.create_empty(name, df.schema)
    (store.delta(name).alias("t").merge(df.alias("s"), f"t.{key} = s.{key}")
     .whenNotMatchedInsertAll().execute())


def build_trips(spark, store, month, run_id):
    bronze = store.read(BRONZE_TRIPS)
    typed = typed_trips(bronze)
    bronze_rows = bronze.count()
    deduped = typed.dropDuplicates(["trip_id"])
    result = apply_expectations(deduped, trip_rules(month))
    silver = flag_reversed(result.passed, reversal_keys(typed))
    order = [n for n, _ in TRIP_COLUMNS] + ["is_reversed", "dq_warnings"]
    silver = silver.select(*order)
    quarantine = (result.quarantined.withColumn("run_id", F.lit(run_id))
                  .withColumn("quarantined_at", F.current_timestamp()))
    merge_new(store, TRIPS, silver)
    merge_new(store, QUARANTINE, quarantine)
    store.delta(TRIPS).optimize().executeCompaction()
    result.unpersist()
    silver_rows = store.read(TRIPS).count()
    t = store.read(TRIPS)
    summary = t.agg(F.sum(F.col("is_reversed").cast("long")).alias("reversed"),
                    F.sum(F.col("surcharges_in_extra").cast("long")).alias("conformed_extra"),
                    F.sum(F.col("is_flex_fare").cast("long")).alias("flex_fare")).first()
    return {
        "bronze_rows": bronze_rows,
        "duplicates_removed": bronze_rows - result.total,
        "rows_checked": result.total,
        "silver_rows": silver_rows,
        "quarantined_rows": store.read(QUARANTINE).count(),
        "quarantined_this_run": result.quarantined_rows,
        "reversed_trips_flagged": int(summary["reversed"] or 0),
        "extra_conformed_rows": int(summary["conformed_extra"] or 0),
        "flex_fare_rows": int(summary["flex_fare"] or 0),
        "rules": result.counts,
    }


def build_zones(spark, store):
    zones = store.read(BRONZE_ZONES).selectExpr(*[f"{e} AS {n}" for n, e in ZONE_COLUMNS])
    rules = [Rule("location_id_present", "location_id IS NOT NULL", "fail", "Every zone has an id.")]
    result = apply_expectations(zones, rules)
    out = result.passed.drop("dq_warnings")
    if out.groupBy("location_id").count().where("count > 1").limit(1).count():
        raise ValueError("duplicate location_id in the zone lookup")
    store.write(out, ZONES)
    result.unpersist()
    return {"rows": store.read(ZONES).count(), "rules": result.counts}
