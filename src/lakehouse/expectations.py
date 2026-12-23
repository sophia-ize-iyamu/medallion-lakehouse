"""Data quality expectations in the style of Delta Live Tables.

- expect: the row is kept, and the rule name goes into its dq_warnings array.
- drop: the row leaves the table and goes to the quarantine table, with the rule name in failed_rules.
- fail: any violation stops the run before anything is written.

A row passes a rule only when its constraint is true, so a null result counts as a failure. A row that fails 2
drop rules counts as dropped for both, and once in the quarantined total."""
from dataclasses import dataclass

from pyspark import StorageLevel
from pyspark.sql import functions as F

ACTIONS = ("expect", "drop", "fail")


@dataclass(frozen=True)
class Rule:
    name: str
    constraint: str
    action: str = "expect"
    description: str = ""

    def __post_init__(self):
        if self.action not in ACTIONS:
            raise ValueError(f"rule {self.name}: unknown action {self.action!r}")


class ExpectationFailed(Exception):
    def __init__(self, failures):
        self.failures = failures
        super().__init__("expect_or_fail rules violated: " +
                         ", ".join(f"{k} ({v} rows)" for k, v in failures.items()))


@dataclass
class QualityResult:
    passed: object        # DataFrame: rows that passed every drop rule, with dq_warnings
    quarantined: object   # DataFrame: rows that failed at least 1 drop rule, with failed_rules
    counts: list          # 1 dict per rule
    total: int
    quarantined_rows: int

    def unpersist(self):
        self.passed.unpersist()


def _ok(rule):
    return f"_ok_{rule.name}"


def _failed_names(rules):
    if not rules:
        return F.array().cast("array<string>")
    return F.filter(F.array(*[F.when(~F.col(_ok(r)), F.lit(r.name)) for r in rules]), lambda x: x.isNotNull())


def apply_expectations(df, rules):
    names = [r.name for r in rules]
    if len(set(names)) != len(names):
        raise ValueError("rule names must be unique")
    flagged = df.select("*", *[F.coalesce(F.expr(r.constraint), F.lit(False)).alias(_ok(r)) for r in rules])
    flagged = (flagged.withColumn("failed_rules", _failed_names([r for r in rules if r.action == "drop"]))
               .withColumn("dq_warnings", _failed_names([r for r in rules if r.action == "expect"])))
    flagged = flagged.persist(StorageLevel.MEMORY_AND_DISK)
    aggs = [F.count(F.lit(1)).alias("_total"),
            F.sum((F.size("failed_rules") > 0).cast("long")).alias("_quarantined")]
    aggs += [F.sum((~F.col(_ok(r))).cast("long")).alias(f"_n_{r.name}") for r in rules]
    row = flagged.agg(*aggs).first()
    total = int(row["_total"])
    counts = []
    for r in rules:
        failed = int(row[f"_n_{r.name}"] or 0)
        counts.append({"rule": r.name, "action": r.action, "constraint": r.constraint,
                       "description": r.description, "rows": total, "passed": total - failed,
                       "failed": failed, "dropped": failed if r.action == "drop" else 0})
    failures = {c["rule"]: c["failed"] for c in counts if c["action"] == "fail" and c["failed"]}
    if failures:
        flagged.unpersist()
        raise ExpectationFailed(failures)
    flags = [_ok(r) for r in rules]
    passed = flagged.where(F.size("failed_rules") == 0).drop(*flags, "failed_rules")
    quarantined = flagged.where(F.size("failed_rules") > 0).drop(*flags, "dq_warnings")
    return QualityResult(passed, quarantined, counts, total, int(row["_quarantined"] or 0))
