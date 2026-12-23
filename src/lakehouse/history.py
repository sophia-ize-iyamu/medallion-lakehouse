"""Delta table history (versions and operations) and table details, without storage locations."""
import json

METRICS = ["numOutputRows", "numFiles", "numAddedFiles", "numRemovedFiles", "numTargetRowsInserted",
           "numSourceRows", "numOutputBytes", "numAddedBytes", "numRemovedBytes"]
PARAMETERS = ["mode", "partitionBy", "predicate", "zOrderBy", "matchedPredicates", "notMatchedPredicates"]


def table_history(store, name):
    rows = store.delta(name).history().orderBy("version").collect()
    out = []
    for r in rows:
        params = {k: v for k, v in (r["operationParameters"] or {}).items() if k in PARAMETERS}
        metrics = {k: int(v) for k, v in (r["operationMetrics"] or {}).items() if k in METRICS}
        out.append({"version": int(r["version"]), "timestamp": r["timestamp"].isoformat(timespec="seconds"),
                    "operation": r["operation"], "parameters": params, "metrics": metrics})
    return out


def all_history(store, names):
    return {n: {"detail": store.detail(n), "history": table_history(store, n)} for n in names}


def dumps(obj):
    return json.dumps(obj, indent=2, default=str)
