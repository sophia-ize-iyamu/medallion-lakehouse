"""Table locations. Tables are named layer.table, such as silver.trips. Locally each one is a path-based Delta
table under a lake root. With a Unity Catalog catalog, each layer is a schema: main.silver.trips."""
import os

from delta.tables import DeltaTable


class TableStore:
    def __init__(self, spark, root=None, catalog=None):
        if not root and not catalog:
            raise ValueError("give a lake root or a catalog")
        self.spark, self.root, self.catalog = spark, root, catalog

    def path(self, name):
        layer, table = name.split(".")
        return os.path.join(self.root, layer, table).replace("\\", "/")

    def full_name(self, name):
        return f"{self.catalog}.{name}"

    def sql_ref(self, name):
        return self.full_name(name) if self.catalog else f"delta.`{self.path(name)}`"

    def exists(self, name):
        if self.catalog:
            return self.spark.catalog.tableExists(self.full_name(name))
        return DeltaTable.isDeltaTable(self.spark, self.path(name))

    def read(self, name):
        if self.catalog:
            return self.spark.table(self.full_name(name))
        return self.spark.read.format("delta").load(self.path(name))

    def write(self, df, name, mode="overwrite", partition_by=None):
        w = df.write.format("delta").mode(mode)
        if mode == "overwrite":
            w = w.option("overwriteSchema", "true")
        if partition_by:
            w = w.partitionBy(*partition_by)
        if self.catalog:
            w.saveAsTable(self.full_name(name))
        else:
            w.save(self.path(name))

    def delta(self, name):
        if self.catalog:
            return DeltaTable.forName(self.spark, self.full_name(name))
        return DeltaTable.forPath(self.spark, self.path(name))

    def create_empty(self, name, schema, partition_by=None):
        """Version 0 of an incremental table: its schema and no rows."""
        self.write(self.spark.createDataFrame([], schema), name, "overwrite", partition_by)

    def detail(self, name):
        d = self.spark.sql(f"DESCRIBE DETAIL {self.sql_ref(name)}").first()
        return {"num_files": int(d["numFiles"]), "size_bytes": int(d["sizeInBytes"]),
                "partition_columns": list(d["partitionColumns"])}
