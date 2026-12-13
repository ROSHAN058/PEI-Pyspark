"""Data quality validation and quarantine routing utilities (pure PySpark DataFrame API)."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from pei_ecommerce.common.config import DataQualityConfig
from pei_ecommerce.common.exceptions import DataQualityError
from pei_ecommerce.common.logging_utils import get_logger

logger = get_logger(__name__)


@dataclass(frozen=True)
class DQReport:
    """Summary metrics emitted after validating a dataset."""

    dataset_name: str
    total_rows: int
    valid_rows: int
    quarantined_rows: int
    null_metrics: dict[str, int]


def split_valid_and_quarantine(
    df: DataFrame,
    dataset_name: str,
    dq_config: DataQualityConfig,
    required_non_null_cols: list[str],
    extra_rules: dict[str, Column] | None = None,
) -> tuple[DataFrame, DataFrame, DQReport]:
    """Evaluate row-level data quality rules and separate valid vs. quarantined records.

    Args:
        df: Input Spark DataFrame.
        dataset_name: Logical dataset name for logging and exception messages.
        dq_config: DataQualityConfig controlling min_row_count and fail_on_error.
        required_non_null_cols: Columns that must be non-null (and non-blank for strings).
        extra_rules: Mapping of `<reason_label> -> boolean Spark Column` where `True` indicates
            a rule violation (row should be quarantined).

    Returns:
        Tuple of `(valid_df, quarantine_df, report)`.
    """
    violation_exprs: list[Column] = []
    for col_name in required_non_null_cols:
        is_missing = F.col(col_name).isNull() | (F.trim(F.col(col_name).cast("string")) == "")
        violation_exprs.append(F.when(is_missing, F.lit(f"missing_{col_name}")))

    if extra_rules:
        for reason, violation_cond in extra_rules.items():
            violation_exprs.append(F.when(violation_cond, F.lit(reason)))

    if violation_exprs:
        reasons_array = F.array_compact(F.array(*violation_exprs))
        flagged = df.withColumn(
            "_dq_reasons",
            F.when(F.size(reasons_array) > 0, F.concat_ws("; ", reasons_array)),
        )
    else:
        flagged = df.withColumn("_dq_reasons", F.lit(None).cast("string"))

    # Single aggregation pass for counts and null diagnostics (avoids multiple scans/caching)
    agg_exprs = [
        F.count(F.lit(1)).alias("_total_rows"),
        F.sum(F.when(F.col("_dq_reasons").isNotNull(), F.lit(1)).otherwise(F.lit(0))).alias(
            "_quarantined_rows"
        ),
    ]
    for col_name in required_non_null_cols:
        agg_exprs.append(
            F.sum(F.when(F.col(col_name).isNull(), F.lit(1)).otherwise(F.lit(0))).alias(
                f"_null_{col_name}"
            )
        )

    stats = flagged.agg(*agg_exprs).collect()[0]
    total_rows = int(stats["_total_rows"] or 0)
    quarantined_rows = int(stats["_quarantined_rows"] or 0)
    valid_rows = total_rows - quarantined_rows
    null_metrics = {
        col_name: int(stats[f"_null_{col_name}"] or 0) for col_name in required_non_null_cols
    }

    report = DQReport(
        dataset_name=dataset_name,
        total_rows=total_rows,
        valid_rows=valid_rows,
        quarantined_rows=quarantined_rows,
        null_metrics=null_metrics,
    )

    logger.info(
        "DQ summary [%s]: total=%d valid=%d quarantined=%d nulls=%s",
        dataset_name,
        report.total_rows,
        report.valid_rows,
        report.quarantined_rows,
        report.null_metrics,
    )

    if total_rows < dq_config.min_row_count:
        raise DataQualityError(
            f"Dataset '{dataset_name}' has {total_rows} rows, below minimum threshold "
            f"{dq_config.min_row_count}."
        )

    if quarantined_rows > 0 and dq_config.fail_on_error:
        raise DataQualityError(
            f"Dataset '{dataset_name}' failed data quality validation with "
            f"{quarantined_rows} invalid row(s) (fail_on_error=true)."
        )

    valid_df = flagged.filter(F.col("_dq_reasons").isNull()).drop("_dq_reasons")
    quarantine_df = (
        flagged.filter(F.col("_dq_reasons").isNotNull())
        .withColumnRenamed("_dq_reasons", "dq_failure_reason")
        .withColumn("_quarantined_at", F.current_timestamp())
    )
    return valid_df, quarantine_df, report