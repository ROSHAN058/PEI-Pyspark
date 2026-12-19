"""Data quality checks evaluated in a single aggregation pass (pure PySpark DataFrame API)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from pei_ecommerce.common.exceptions import DataQualityError
from pei_ecommerce.common.logging_utils import get_logger

logger = get_logger(__name__)


@dataclass(frozen=True)
class Check:
    """A row-level rule where `violation` is a boolean Column that is True for bad rows.

    fail=True  -> raise DataQualityError if any row violates (hard contract)
    fail=False -> log a WARNING (known data reality, surfaced not hidden)
    """

    name: str
    violation: Column
    fail: bool = True


def run_checks(
    df: DataFrame,
    dataset: str,
    checks: Sequence[Check] = (),
    unique_key: Sequence[str] | None = None,
    min_rows: int = 1,
) -> dict[str, int]:
    """Evaluate all checks in ONE Spark action and return violation counts."""
    aggs = [F.count(F.lit(1)).alias("_total_rows")]
    if unique_key:
        aggs.append(F.count_distinct(*[F.col(c) for c in unique_key]).alias("_distinct_keys"))
    aggs += [
        F.sum(F.when(chk.violation, 1).otherwise(0)).alias(f"_chk_{i}")
        for i, chk in enumerate(checks)
    ]

    row = df.agg(*aggs).first()
    total = int(row["_total_rows"] or 0)
    results: dict[str, int] = {"total_rows": total}
    errors: list[str] = []

    if total < min_rows:
        errors.append(f"row count {total} is below minimum {min_rows}")

    if unique_key:
        duplicates = total - int(row["_distinct_keys"] or 0)
        results[f"duplicate_{'_'.join(unique_key)}"] = duplicates
        if duplicates:
            errors.append(f"{duplicates} duplicate row(s) on key {list(unique_key)}")

    for i, chk in enumerate(checks):
        bad = int(row[f"_chk_{i}"] or 0)
        results[chk.name] = bad
        if bad and chk.fail:
            errors.append(f"{chk.name}: {bad} row(s)")
        elif bad:
            logger.warning("DQ WARN [%s] %s: %d row(s)", dataset, chk.name, bad)

    logger.info("DQ summary [%s]: %s", dataset, results)
    if errors:
        raise DataQualityError(f"Data quality failed for '{dataset}': " + "; ".join(errors))
    return results


def dq(check: bool, message: str, *, fail: bool = True) -> None:
    """Simple boolean gate for notebooks / ad-hoc checks."""
    if check:
        logger.info("DQ OK: %s", message)
        return
    if fail:
        raise DataQualityError(f"DQ FAIL: {message}")
    logger.warning("DQ FAIL: %s", message)
