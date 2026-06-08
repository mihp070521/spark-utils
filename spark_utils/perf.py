"""Performance optimization helpers."""
from pyspark.sql import DataFrame
from pyspark.storagelevel import StorageLevel


def optimize_repartition(df: DataFrame, num_partitions: int | None = None, partition_by: str | list | None = None) -> DataFrame:
    """Repartition DataFrame for optimal performance."""
    if partition_by:
        if isinstance(partition_by, str):
            partition_by = [partition_by]
        return df.repartition(num_partitions, *[df[c] for c in partition_by])
    return df.repartition(num_partitions)


def cache_and_count(df: DataFrame, level: StorageLevel = StorageLevel.MEMORY_AND_DISK) -> tuple[DataFrame, int]:
    """Cache DataFrame and trigger materialization with count."""
    cached = df.persist(level)
    count = cached.count()
    return cached, count


def broadcast_join(left: DataFrame, right: DataFrame, on: str, how: str = "inner") -> DataFrame:
    """Join with broadcast hint for small tables."""
    from pyspark.sql.functions import broadcast
    return left.join(broadcast(right), on=on, how=how)


def optimize_shuffle(spark, shuffle_partitions: int = 200):
    """Set shuffle partitions for better performance."""
    spark.conf.set("spark.sql.shuffle.partitions", str(shuffle_partitions))
