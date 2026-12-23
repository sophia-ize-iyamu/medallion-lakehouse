import datetime as dt
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))

MONTH = "2024-01"
TRIP_SCHEMA = ("VendorID INT, tpep_pickup_datetime TIMESTAMP_NTZ, tpep_dropoff_datetime TIMESTAMP_NTZ, "
               "passenger_count BIGINT, trip_distance DOUBLE, RatecodeID BIGINT, store_and_fwd_flag STRING, "
               "PULocationID INT, DOLocationID INT, payment_type BIGINT, fare_amount DOUBLE, extra DOUBLE, "
               "mta_tax DOUBLE, tip_amount DOUBLE, tolls_amount DOUBLE, improvement_surcharge DOUBLE, "
               "total_amount DOUBLE, congestion_surcharge DOUBLE, Airport_fee DOUBLE")


def t(day, hh, mm, year=2024, month=1):
    return dt.datetime(year, month, day, hh, mm)


def trip(vendor, pu_ts, do_ts, pu, do, fare, extra, tip, tolls, total, cong=2.5, airport=0.0, pc=1, dist=3.0,
         rate=1, flag="N", pay=1, mta=0.5, impr=1.0):
    return (vendor, pu_ts, do_ts, pc, dist, rate, flag, pu, do, pay, fare, extra, mta, tip, tolls, impr, total,
            cong, airport)


# Hand-made rows, each with a known outcome in silver
NORMAL = trip(2, t(15, 10, 0), t(15, 10, 20), 161, 236, 20.0, 0.0, 4.0, 0.0, 28.0)
SURCHARGES_IN_EXTRA = trip(1, t(15, 11, 0), t(15, 11, 40), 132, 236, 70.0, 5.75, 10.0, 6.94, 94.19, airport=1.75)
OUT_OF_MONTH = trip(2, dt.datetime(2002, 12, 31, 23, 0), dt.datetime(2003, 1, 1, 0, 10), 161, 236, 20.0, 0.0,
                    4.0, 0.0, 28.0)
TWIN = trip(2, t(16, 9, 0), t(16, 9, 12), 48, 68, 12.0, 0.0, 0.0, 0.0, 16.0, pay=4)
REVERSAL = trip(2, t(16, 9, 0), t(16, 9, 12), 48, 68, -12.0, 0.0, 0.0, 0.0, -16.0, cong=-2.5, pay=4, mta=-0.5,
                impr=-1.0)
FLEX = (2, t(17, 8, 0), t(17, 8, 15), None, 2.1, None, None, 237, 236, 0, 15.0, 0.0, 0.5, 3.0, 0.0, 1.0, 22.0,
        None, None)
UNKNOWN_ZONE = trip(1, t(17, 12, 0), t(17, 12, 30), 264, 132, 30.0, 0.0, 0.0, 0.0, 34.0)
BACKWARDS = trip(6, t(18, 10, 0), t(18, 9, 50), 161, 236, 20.0, 0.0, 4.0, 0.0, 28.0)
ROWS = [NORMAL, SURCHARGES_IN_EXTRA, NORMAL, OUT_OF_MONTH, REVERSAL, TWIN, FLEX, UNKNOWN_ZONE, BACKWARDS]
ZONES_CSV = ('"LocationID","Borough","Zone","service_zone"\n1,"EWR","Newark Airport","EWR"\n'
             '48,"Manhattan","Clinton East","Yellow Zone"\n68,"Manhattan","East Chelsea","Yellow Zone"\n'
             '132,"Queens","JFK Airport","Airports"\n161,"Manhattan","Midtown Center","Yellow Zone"\n'
             '236,"Manhattan","Upper East Side North","Yellow Zone"\n'
             '237,"Manhattan","Upper East Side South","Yellow Zone"\n264,"Unknown","N/A","N/A"\n'
             '265,"N/A","Outside of NYC","N/A"\n')


@pytest.fixture(scope="session")
def spark():
    from lakehouse.spark import get_spark
    s = get_spark(app="medallion-tests", ui=False, shuffle_partitions=2, driver_memory="2g")
    yield s
    s.stop()


def write_sources(spark, folder):
    os.makedirs(folder, exist_ok=True)
    trips = os.path.join(folder, "trips.parquet")
    spark.createDataFrame(ROWS, TRIP_SCHEMA).coalesce(1).write.mode("overwrite").parquet(trips)
    zones = os.path.join(folder, "zones.csv")
    with open(zones, "w", encoding="utf-8") as f:
        f.write(ZONES_CSV)
    return trips, zones


@pytest.fixture(scope="session")
def lake(spark, tmp_path_factory):
    """A small lake built once from the hand-made rows: bronze, silver and gold."""
    from lakehouse import bronze, gold, silver
    from lakehouse.store import TableStore
    base = tmp_path_factory.mktemp("lake")
    trips, zones = write_sources(spark, str(base / "src"))
    store = TableStore(spark, root=str(base / "lake"))
    out = {"store": store,
           "bronze_trips": bronze.ingest_trips(spark, store, trips, "a" * 64, "test-1"),
           "bronze_zones": bronze.ingest_zones(spark, store, zones, "b" * 64, "test-1")}
    out["zones"] = silver.build_zones(spark, store)
    out["silver"] = silver.build_trips(spark, store, MONTH, "test-1")
    out["gold"] = gold.build_gold(spark, store)
    out["paths"] = (trips, zones)
    return out
