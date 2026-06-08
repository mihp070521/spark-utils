"""PySpark I/O helpers for Delta, Parquet, and JDBC."""
from typing import Any


def read_delta(spark, path: str, **options):
    """Read a Delta table."""
    return spark.read.format("delta").options(**options).load(path)


def write_delta(df, path: str, mode: str = "overwrite", partition_by: str | list | None = None, **options):
    """Write a DataFrame as a Delta table."""
    writer = df.write.format("delta").mode(mode).options(**options)
    if partition_by:
        if isinstance(partition_by, str):
            partition_by = [partition_by]
        writer = writer.partitionBy(*partition_by)
    writer.save(path)


def read_parquet_jdbc(spark, jdbc_url: str, query: str, properties: dict | None = None):
    """Read from JDBC into a DataFrame, then cache as Parquet."""
    props = properties or {}
    return spark.read.jdbc(url=jdbc_url, table=f"({query}) AS sub", properties=props)


def write_parquet(df, path: str, mode: str = "overwrite", compression: str = "snappy"):
    """Write DataFrame as Parquet with compression."""
    df.write.mode(mode).option("compression", compression).parquet(path)
