# spark-utils

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/downloads/)

PySpark utility functions for common data engineering tasks — I/O, transforms, schema management, and performance tuning.

## Quick Start

```python
from spark_utils import dedup, write_delta, optimize_repartition

# Deduplicate
df_clean = dedup(df, key_columns=["user_id"], order_column="updated_at")

# Write as Delta
write_delta(df_clean, "s3://bucket/delta/users", partition_by="date")

# Optimize
df_opt = optimize_repartition(df_clean, partition_by=["date", "region"])
```

## Modules

### I/O (`spark_utils.io`)
- `read_delta` / `write_delta` — Delta Lake read/write
- `read_parquet_jdbc` — JDBC to DataFrame
- `write_parquet` — Parquet with compression

### Transforms (`spark_utils.transforms`)
- `dedup` — deduplicate with optional ordering
- `pivot` — pivot tables
- `add_window_rank` — window-based ranking
- `add_rolling_avg` — rolling averages

### Schema (`spark_utils.schema`)
- `infer_schema` — infer from Python records
- `validate_schema` — check DataFrame against expected schema
- `merge_schemas` — combine multiple schemas

### Performance (`spark_utils.perf`)
- `optimize_repartition` — smart repartitioning
- `cache_and_count` — cache + materialize
- `broadcast_join` — broadcast small tables

## License

[MIT](LICENSE)
