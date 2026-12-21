"""A small, explicit data quality layer.

Each check returns a CheckResult. Results for a run are appended to ops/dq_results, and any
failed check with severity "error" stops the job before downstream steps read bad data.
"""
from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

log = logging.getLogger(__name__)

DQ_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()),
    T.StructField("checked_at", T.TimestampType()),
    T.StructField("table_name", T.StringType()),
    T.StructField("check_name", T.StringType()),
    T.StructField("severity", T.StringType()),
    T.StructField("passed", T.BooleanType()),
    T.StructField("observed", T.DoubleType()),
    T.StructField("threshold", T.DoubleType()),
    T.StructField("details", T.StringType()),
])


class DataQualityError(RuntimeError):
    pass


@dataclass
class CheckResult:
    table_name: str
    check_name: str
    passed: bool
    observed: float
    threshold: float | None = None
    severity: str = "error"
    details: str = ""
    checked_at: datetime = field(default_factory=lambda: datetime.now(UTC).replace(tzinfo=None))


def row_count_at_least(df: DataFrame, table: str, minimum: int, severity: str = "error") -> CheckResult:
    n = df.count()
    return CheckResult(table, "row_count_at_least", n >= minimum, n, minimum, severity)


def not_null(df: DataFrame, table: str, columns: Sequence[str], severity: str = "error") -> CheckResult:
    cond = None
    for c in columns:
        cond = F.col(c).isNull() if cond is None else cond | F.col(c).isNull()
    n = df.where(cond).count()
    return CheckResult(table, f"not_null({','.join(columns)})", n == 0, n, 0, severity)


def unique(df: DataFrame, table: str, keys: Sequence[str], severity: str = "error") -> CheckResult:
    dupes = df.groupBy(*keys).count().where("count > 1").count()
    return CheckResult(table, f"unique({','.join(keys)})", dupes == 0, dupes, 0, severity)


def in_range(df: DataFrame, table: str, column: str, lo: float, hi: float, severity: str = "error") -> CheckResult:
    n = df.where((F.col(column) < lo) | (F.col(column) > hi)).count()
    return CheckResult(table, f"in_range({column},{lo},{hi})", n == 0, n, 0, severity)


def ratio_at_most(numerator: float, denominator: float, table: str, name: str, maximum: float,
                  severity: str = "error") -> CheckResult:
    ratio = numerator / denominator if denominator else 0.0
    return CheckResult(table, name, ratio <= maximum, round(ratio, 6), maximum, severity,
                       details=f"{numerator:.6g}/{denominator:.6g}")


def ratio_at_least(numerator: float, denominator: float, table: str, name: str, minimum: float,
                   severity: str = "error") -> CheckResult:
    ratio = numerator / denominator if denominator else 0.0
    return CheckResult(table, name, ratio >= minimum, round(ratio, 6), minimum, severity,
                       details=f"{numerator:.6g}/{denominator:.6g}")


def close_to(observed: float, expected: float, table: str, name: str, rel_tol: float = 1e-6,
             severity: str = "error") -> CheckResult:
    """Conservation checks: e.g. population in == population out, within float tolerance."""
    diff = abs(observed - expected) / expected if expected else abs(observed)
    return CheckResult(table, name, diff <= rel_tol, round(diff, 12), rel_tol, severity,
                       details=f"observed={observed:.6f} expected={expected:.6f}")


def valid_geometries(df: DataFrame, table: str, column: str = "geometry", severity: str = "error") -> CheckResult:
    n = df.where(f"{column} IS NULL OR NOT ST_IsValid({column})").count()
    return CheckResult(table, f"valid_geometry({column})", n == 0, n, 0, severity)


def record(spark: SparkSession, results: Sequence[CheckResult], run_id: str, dq_path: str | None) -> None:
    """Log and persist results; raise if any error-severity check failed."""
    for r in results:
        level = logging.INFO if r.passed else (logging.ERROR if r.severity == "error" else logging.WARNING)
        log.log(level, "DQ %-4s %s %s observed=%s threshold=%s %s",
                "PASS" if r.passed else "FAIL", r.table_name, r.check_name, r.observed, r.threshold, r.details)
    if dq_path and results:
        rows = [(run_id, r.checked_at, r.table_name, r.check_name, r.severity, r.passed,
                 float(r.observed), None if r.threshold is None else float(r.threshold), r.details)
                for r in results]
        spark.createDataFrame(rows, DQ_SCHEMA).coalesce(1).write.mode("append").parquet(dq_path)
    failed = [r for r in results if not r.passed and r.severity == "error"]
    if failed:
        names = ", ".join(f"{r.table_name}:{r.check_name}" for r in failed)
        raise DataQualityError(f"{len(failed)} data quality check(s) failed: {names}")
