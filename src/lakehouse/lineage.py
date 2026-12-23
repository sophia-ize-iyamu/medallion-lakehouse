"""Column-level lineage from bronze to gold, built from the same column specs that build the tables.

Each edge lists 1 output column, its input columns and the SQL that makes it. Field names follow the OpenLineage
column lineage facet: inputFields, transformationDescription and transformationType. Indirect inputs, such as
join keys, filters and group-by keys, are listed per table."""
import re

from . import gold, silver

AGG_RE = re.compile(r"\b(COUNT|SUM|AVG|MIN|MAX)\s*\(", re.I)
STRING_RE = re.compile(r"'[^']*'")
QUALIFIED_RE = re.compile(r"\b([A-Za-z_]\w*)\.([A-Za-z_]\w*)\b")
WORD_RE = re.compile(r"\b[A-Za-z_]\w*\b")

BRONZE_TRIP_COLUMNS = ["VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count",
                       "trip_distance", "RatecodeID", "store_and_fwd_flag", "PULocationID", "DOLocationID",
                       "payment_type", "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
                       "improvement_surcharge", "total_amount", "congestion_surcharge", "Airport_fee",
                       "_source_file", "_source_sha256", "_batch_id", "_ingest_ts"]
BRONZE_ZONE_COLUMNS = ["LocationID", "Borough", "Zone", "service_zone", "_source_file", "_source_sha256",
                       "_batch_id", "_ingest_ts"]


def sources(expr, inputs):
    """Input columns that expr reads. inputs maps an alias (or None for unqualified names) to
    (table, columns). Matching is case-insensitive, as in Spark SQL."""
    text = STRING_RE.sub("''", expr)
    found = []
    for alias, col in QUALIFIED_RE.findall(text):
        if alias in inputs:
            table, cols = inputs[alias]
            match = [c for c in cols if c.lower() == col.lower()]
            if match:
                found.append(f"{table}.{match[0]}")
    if None in inputs:
        table, cols = inputs[None]
        lower = {c.lower(): c for c in cols}
        bare = QUALIFIED_RE.sub(" ", text)
        for w in WORD_RE.findall(bare):
            if w.lower() in lower:
                found.append(f"{table}.{lower[w.lower()]}")
    return sorted(set(found))


def kind(expr, inputs_found, name):
    if AGG_RE.search(expr):
        return "AGGREGATION"
    if len(inputs_found) == 1 and inputs_found[0].split(".")[-1] == expr.split(".")[-1].strip():
        return "IDENTITY"
    return "TRANSFORMATION"


def _edges(table, columns, inputs):
    out = []
    for name, expr in columns:
        found = sources(expr, inputs)
        out.append({"output": f"{table}.{name}", "inputFields": found, "transformationDescription": expr,
                    "transformationType": kind(expr, found, name)})
    return out


def build_lineage(spark=None):
    edges, indirect = [], []
    silver_out = [n for n, _ in silver.TRIP_COLUMNS]
    edges += _edges(silver.TRIPS, silver.TRIP_COLUMNS, {None: (silver.BRONZE_TRIPS, BRONZE_TRIP_COLUMNS)})
    edges += _edges(silver.ZONES, silver.ZONE_COLUMNS, {None: (silver.BRONZE_ZONES, BRONZE_ZONE_COLUMNS)})
    keys = silver.REVERSAL_KEYS + ["total_amount"]
    edges.append({"output": f"{silver.TRIPS}.is_reversed", "inputFields": [f"{silver.TRIPS}.{k}" for k in keys],
                  "transformationDescription": "a negative-total row with the same keys and the negated total "
                                               "exists", "transformationType": "TRANSFORMATION"})
    edges.append({"output": f"{silver.TRIPS}.dq_warnings", "inputFields": [],
                  "transformationDescription": "names of the expect rules the row failed",
                  "transformationType": "TRANSFORMATION"})
    silver_cols = silver_out + ["is_reversed", "dq_warnings"]
    edges += _edges(gold.FACT, gold.FACT_COLUMNS, {None: (silver.TRIPS, silver_cols)})
    zone_cols = [n for n, _ in silver.ZONE_COLUMNS]
    edges += _edges(gold.DIM_ZONE, gold.ZONE_DIM_COLUMNS, {None: (silver.ZONES, zone_cols)})
    fact_cols = [n for n, _ in gold.FACT_COLUMNS]
    edges += _edges(gold.DIM_DATE, gold.DATE_DIM_COLUMNS, {None: (gold.FACT, fact_cols)})
    columns = {gold.FACT: fact_cols, gold.DIM_ZONE: [n for n, _ in gold.ZONE_DIM_COLUMNS],
               gold.DIM_DATE: [n for n, _ in gold.DATE_DIM_COLUMNS]}
    for name, (key, label, _) in gold.STATIC_DIMS.items():
        for col in (key, label):
            edges.append({"output": f"{name}.{col}", "inputFields": [],
                          "transformationDescription": "constant from the TLC data dictionary",
                          "transformationType": "TRANSFORMATION"})
    for table, spec in gold.AGGREGATES.items():
        inputs = {a: (t, columns[t]) for a, t in spec["inputs"].items()}
        edges += _edges(table, spec["group_by"] + spec["measures"], inputs)
        joins = [s for _, cond in spec["joins"] for s in sources(cond, inputs)]
        indirect.append({"table": table, "subtype": "JOIN", "inputFields": sorted(set(joins))})
        indirect.append({"table": table, "subtype": "FILTER", "inputFields": sources(spec["filter"], inputs),
                         "transformationDescription": spec["filter"]})
        indirect.append({"table": table, "subtype": "GROUP_BY",
                         "inputFields": sorted({s for _, e in spec["group_by"] for s in sources(e, inputs)})})
    return {"edges": edges, "indirect": indirect, "bronze_to_gold": resolve(edges)}


def resolve(edges):
    """For every gold column, the bronze columns it comes from, found by walking the edges back."""
    parents = {e["output"]: e["inputFields"] for e in edges}
    memo = {}

    def roots(col):
        if col in memo:
            return memo[col]
        if col.startswith("bronze."):
            return {col}
        memo[col] = set()
        found = set()
        for p in parents.get(col, []):
            found |= roots(p)
        memo[col] = found
        return found

    return {e["output"]: sorted(roots(e["output"])) for e in edges if e["output"].startswith("gold.")}
