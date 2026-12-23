"""The Spark session with Delta Lake.

On Databricks the cluster session is returned as it is. Elsewhere a local session is built. On Windows without
HADOOP_HOME, Hadoop needs winutils.exe for file permissions, so the session loads the Delta jars and the small
file system shim in java/ from MEDALLION_JARS (built by src/windows_setup.py) instead."""
import glob
import os
import time

from pyspark.sql import SparkSession

DELTA_EXTENSION = "io.delta.sql.DeltaSparkSessionExtension"
DELTA_CATALOG = "org.apache.spark.sql.delta.catalog.DeltaCatalog"


def on_databricks():
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def needs_windows_shim():
    return os.name == "nt" and not os.environ.get("HADOOP_HOME")


def get_spark(app="medallion-lakehouse", ui=True, shuffle_partitions=16, driver_memory=None):
    if on_databricks():
        return SparkSession.builder.getOrCreate()
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    b = (SparkSession.builder.master(os.environ.get("SPARK_MASTER", "local[*]")).appName(app)
         .config("spark.sql.extensions", DELTA_EXTENSION)
         .config("spark.sql.catalog.spark_catalog", DELTA_CATALOG)
         .config("spark.driver.memory", driver_memory or os.environ.get("SPARK_DRIVER_MEMORY", "6g"))
         .config("spark.driver.host", "127.0.0.1")
         .config("spark.driver.bindAddress", "127.0.0.1")
         .config("spark.ui.enabled", "true" if ui else "false")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
         .config("spark.sql.session.timeZone", "UTC"))
    if needs_windows_shim():
        jars_dir = os.environ.get("MEDALLION_JARS")
        if not jars_dir:
            raise RuntimeError("On Windows without HADOOP_HOME, run src/windows_setup.py and set MEDALLION_JARS")
        jars = sorted(glob.glob(os.path.join(jars_dir, "*.jar")))
        b = (b.config("spark.driver.extraClassPath", os.pathsep.join(jars))
             .config("spark.hadoop.fs.file.impl", "lakehouse.winfs.WinLocalFileSystem")
             .config("spark.hadoop.fs.AbstractFileSystem.file.impl", "lakehouse.winfs.WinLocalFs"))
    else:
        from delta import configure_spark_with_delta_pip
        if os.environ.get("MEDALLION_IVY_DIR"):
            b = b.config("spark.jars.ivy", os.environ["MEDALLION_IVY_DIR"])
        b = configure_spark_with_delta_pip(b)
    for attempt in range(3):
        try:
            spark = b.getOrCreate()
            break
        except PermissionError:
            # On Windows the JVM can still hold the gateway file for a moment when Python opens it
            if attempt == 2:
                raise
            time.sleep(2)
    spark.sparkContext.setLogLevel("ERROR")
    return spark
