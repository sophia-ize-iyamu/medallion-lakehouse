"""Bronze: the source files as delivered, plus load metadata.

Trip columns keep their source names and types, and the zone lookup stays as strings. Each load adds the file
name, the file's SHA-256, a batch id and the load time. A file whose SHA-256 is already in the table is skipped,
so a rerun adds no rows."""
from pyspark.sql import functions as F

TRIPS, ZONES = "bronze.trips_raw", "bronze.zones_raw"
META_COLUMNS = ["_source_file", "_source_sha256", "_batch_id", "_ingest_ts"]


def already_loaded(store, table, sha256):
    if not store.exists(table):
        return False
    return store.read(table).where(F.col("_source_sha256") == sha256).limit(1).count() > 0


def with_load_metadata(df, sha256, batch_id):
    return (df.withColumn("_source_file", F.col("_metadata.file_name"))
            .withColumn("_source_sha256", F.lit(sha256))
            .withColumn("_batch_id", F.lit(batch_id))
            .withColumn("_ingest_ts", F.current_timestamp()))


def _ingest(store, table, df, sha256, batch_id):
    if already_loaded(store, table, sha256):
        return {"table": table, "skipped": True, "rows_added": 0}
    store.write(with_load_metadata(df, sha256, batch_id), table, mode="append")
    added = store.read(table).where(F.col("_source_sha256") == sha256).count()
    return {"table": table, "skipped": False, "rows_added": added}


def ingest_trips(spark, store, path, sha256, batch_id):
    return _ingest(store, TRIPS, spark.read.parquet(path), sha256, batch_id)


def ingest_zones(spark, store, path, sha256, batch_id):
    raw = spark.read.option("header", True).option("inferSchema", False).csv(path)
    return _ingest(store, ZONES, raw, sha256, batch_id)
