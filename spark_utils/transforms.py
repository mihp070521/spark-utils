"""PySpark transformation helpers."""
from typing import Sequence
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def dedup(df: DataFrame, key_columns: Sequence[str], order_column: str | None = None) -> DataFrame:
    """Deduplicate by key columns, keeping latest by order_column if specified."""
    if order_column:
        w = Window.partitionBy(*key_columns).orderBy(F.col(order_column).desc())
        return df.withColumn("_rank", F.row_number().over(w)).filter(F.col("_rank") == 1).drop("_rank")
    return df.dropDuplicates(list(key_columns))


def pivot(df: DataFrame, index: str, pivot_col: str, value_col: str, agg: str = "sum") -> DataFrame:
    """Pivot a DataFrame."""
    return df.groupBy(index).pivot(pivot_col).agg({value_col: agg})


def add_window_rank(
    df: DataFrame,
    partition_by: Sequence[str],
    order_by: str,
    rank_col: str = "rank",
    descending: bool = True,
) -> DataFrame:
    """Add a rank column using window functions."""
    order = F.col(order_by).desc() if descending else F.col(order_by).asc()
    w = Window.partitionBy(*partition_by).orderBy(order)
    return df.withColumn(rank_col, F.row_number().over(w))


def add_rolling_avg(
    df: DataFrame,
    partition_by: str,
    order_by: str,
    value_col: str,
    window_days: int,
    result_col: str | None = None,
) -> DataFrame:
    """Add a rolling average column."""
    result_col = result_col or f"{value_col}_avg_{window_days}d"
    w = Window.partitionBy(partition_by).orderBy(order_by).rowsBetween(-window_days, 0)
    return df.withColumn(result_col, F.avg(value_col).over(w))
