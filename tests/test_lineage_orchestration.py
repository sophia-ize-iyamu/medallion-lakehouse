import hashlib
import json
import os

import pytest
import yaml
from conftest import ROOT
from download_data import verify

from lakehouse import gold, lineage
from lakehouse.runner import load_job, run_graph, task_graph, topo_order
from lakehouse.tasks import TASKS, lineage_check
from lakehouse.tuning import digest, plan_metrics


def test_sources_reads_qualified_and_bare_names_and_skips_strings():
    inputs = {None: ("silver.trips", ["pickup_date", "fare_amount"])}
    assert lineage.sources("CAST(date_format(pickup_date, 'fare_amount') AS INT)", inputs) == \
        ["silver.trips.pickup_date"]
    q = {"f": ("gold.fact_trip", ["total_amount"]), "z": ("gold.dim_zone", ["borough"])}
    assert lineage.sources("SUM(f.total_amount) + z.borough", q) == ["gold.dim_zone.borough",
                                                                      "gold.fact_trip.total_amount"]


def test_every_gold_column_traces_back_to_bronze():
    lin = lineage.build_lineage()
    static = {f"{t}.{c}" for t, (k, v, _) in gold.STATIC_DIMS.items() for c in (k, v)}
    missing = [col for col, roots in lin["bronze_to_gold"].items() if not roots and col not in static]
    assert missing == []
    assert lin["bronze_to_gold"]["gold.agg_daily_zone_revenue.revenue"] == ["bronze.trips_raw.total_amount"]
    assert "bronze.zones_raw.Borough" in lin["bronze_to_gold"]["gold.agg_borough_flows.pu_borough"]


def test_lineage_matches_the_built_tables(lake):
    check = lineage_check(lake["store"], lineage.build_lineage())
    assert all(not v["missing_from_lineage"] and not v["not_in_table"] for v in check.values()), check


def test_runner_order_respects_dependencies():
    graph = task_graph(load_job())
    order = topo_order(graph)
    for key, (_, deps) in graph.items():
        assert all(order.index(d) < order.index(key) for d in deps)
    assert order[0] == "verify_sources"


def test_runner_rejects_a_cycle():
    with pytest.raises(ValueError, match="cycle"):
        topo_order({"a": ("a", ["b"]), "b": ("b", ["a"])})


def test_failed_task_skips_only_its_downstream_tasks():
    calls = []

    def ok(name):
        return lambda ctx: calls.append(name)

    def boom(ctx):
        raise RuntimeError("boom")

    graph = {"a": ("a", []), "b": ("b", ["a"]), "c": ("c", ["b"]), "d": ("d", ["a"])}
    recs = {r["task_key"]: r["status"] for r in run_graph(graph, {"a": ok("a"), "b": boom, "c": ok("c"),
                                                                  "d": ok("d")}, None, log=lambda m: None)}
    assert recs == {"a": "SUCCESS", "b": "FAILED", "c": "UPSTREAM_FAILED", "d": "SUCCESS"}
    assert calls == ["a", "d"]


def test_bundle_and_job_json_define_the_same_graph():
    with open(os.path.join(ROOT, "workflows", "medallion_job.json"), encoding="utf-8") as f:
        exported = json.load(f)
    assert task_graph(exported) == task_graph(load_job())
    assert set(n for n, _ in task_graph(exported).values()) == set(TASKS)
    with open(os.path.join(ROOT, "databricks.yml"), encoding="utf-8") as f:
        bundle = yaml.safe_load(f)
    assert bundle["include"] == ["resources/*.yml"] and "${" not in json.dumps(exported)


def test_plan_metrics_reads_spark_ui_nodes():
    nodes = [{"nodeName": "Scan parquet", "metrics": [{"name": "number of files read", "value": "12"},
                                                      {"name": "size of files read", "value": "1.5 MiB"}]},
             {"nodeName": "BroadcastHashJoin", "metrics": []}]
    assert plan_metrics(nodes) == {"files_read": 12, "bytes_read": 1572864, "joins": ["BroadcastHashJoin"]}


def test_digest_ignores_row_order():
    assert digest([(1, "a"), (2, "b")]) == digest([(2, "b"), (1, "a")])
    assert digest([(1, 0.1 + 0.2)]) == digest([(1, 0.3)])


def test_hash_check_rejects_a_changed_file(tmp_path):
    p = tmp_path / "f.bin"
    p.write_bytes(b"trip data")
    good = hashlib.sha256(b"trip data").hexdigest()
    assert verify(str(p), good) == good
    p.write_bytes(b"trip data, edited")
    with pytest.raises(ValueError):
        verify(str(p), good)
