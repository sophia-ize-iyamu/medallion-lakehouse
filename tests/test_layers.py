from decimal import Decimal

from conftest import MONTH, ROWS

from lakehouse import bronze, gold, silver
from lakehouse.silver import month_bounds


def silver_rows(lake):
    return {(r["vendor_id"], r["pu_location_id"], str(r["total_amount"])): r
            for r in lake["store"].read(silver.TRIPS).collect()}


def test_bronze_adds_load_metadata(lake):
    df = lake["store"].read(bronze.TRIPS)
    assert set(bronze.META_COLUMNS) <= set(df.columns)
    r = df.first()
    assert r["_source_file"].endswith(".parquet") and "/" not in r["_source_file"]
    assert lake["bronze_trips"]["rows_added"] == len(ROWS)


def test_bronze_skips_a_file_it_already_loaded(spark, lake):
    trips, _ = lake["paths"]
    again = bronze.ingest_trips(spark, lake["store"], trips, "a" * 64, "test-2")
    assert again == {"table": bronze.TRIPS, "skipped": True, "rows_added": 0}
    assert lake["store"].read(bronze.TRIPS).count() == len(ROWS)


def test_silver_types_and_names(lake):
    types = dict(lake["store"].read(silver.TRIPS).dtypes)
    assert types["fare_amount"] == "decimal(10,2)" and types["vendor_id"] == "int"
    assert types["store_and_fwd"] == "boolean" and types["pickup_ts"] == "timestamp_ntz"
    assert "airport_fee" in types and "Airport_fee" not in types


def test_silver_counts(lake):
    s = lake["silver"]
    assert s["bronze_rows"] == 9 and s["duplicates_removed"] == 1
    assert s["rows_checked"] == 8 and s["quarantined_rows"] == 3 and s["silver_rows"] == 5


def test_quarantine_names_the_rules_that_fired(lake):
    q = {r["vendor_id"]: sorted(r["failed_rules"]) for r in lake["store"].read(silver.QUARANTINE).collect()
         if r["vendor_id"] == 6 or str(r["total_amount"]) == "-16.00"}
    assert q[6] == ["dropoff_after_pickup"]
    assert q[2] == ["amounts_not_negative"]
    months = [r for r in lake["store"].read(silver.QUARANTINE).collect() if "pickup_in_month" in r["failed_rules"]]
    assert len(months) == 1 and months[0]["pickup_ts"].year == 2002


def test_surcharges_come_out_of_extra(lake):
    r = silver_rows(lake)[(1, 132, "94.19")]
    assert r["surcharges_in_extra"] and r["extra_reported"] == Decimal("5.75") and r["extra"] == Decimal("1.50")
    assert "total_equals_parts" not in r["dq_warnings"]


def test_reversed_trip_is_flagged(lake):
    rows = silver_rows(lake)
    assert rows[(2, 48, "16.00")]["is_reversed"]
    assert not rows[(2, 161, "28.00")]["is_reversed"]


def test_flex_fare_row_keeps_its_warnings(lake):
    r = silver_rows(lake)[(2, 237, "22.00")]
    assert r["is_flex_fare"] and r["passenger_count"] is None
    assert {"passenger_count_present", "total_equals_parts"} <= set(r["dq_warnings"])


def test_silver_rerun_adds_no_rows(spark, lake):
    again = silver.build_trips(spark, lake["store"], MONTH, "test-2")
    assert again["silver_rows"] == 5 and again["quarantined_rows"] == 3


def test_month_bounds_roll_over_december():
    assert month_bounds("2024-12") == ("2024-12-01 00:00:00", "2025-01-01 00:00:00")


def test_aggregates_add_up_to_the_kept_fact_rows(lake):
    g = lake["gold"]
    assert g["fact_trips_kept"] == 4 and g["reversed_trips"] == 1
    assert all(c["equal"] for c in g["aggregate_checks"].values())
    rev = lake["store"].read("gold.agg_daily_zone_revenue").groupBy().sum("revenue").first()[0]
    assert float(rev) == g["fact_revenue_kept"]


def test_dimension_keys_are_unique_and_complete(lake):
    store = lake["store"]
    for name in [gold.DIM_ZONE, gold.DIM_DATE, gold.DIM_PAYMENT, gold.DIM_VENDOR, gold.DIM_RATE]:
        df = store.read(name)
        key = df.columns[0]
        assert df.select(key).distinct().count() == df.count()
    assert lake["gold"]["zone_key_orphans"] == 0


def test_date_dimension_uses_iso_weekdays(lake):
    d = {r["date_key"]: (r["day_of_week"], r["day_name"], r["is_weekend"])
         for r in lake["store"].read(gold.DIM_DATE).collect()}
    assert d[20240115] == (1, "Monday", False)
    assert d[20240117] == (3, "Wednesday", False)
