"""Schema inference, validation, and merging."""
from typing import Any
from pyspark.sql import DataFrame
from pyspark.sql.types import StructType, StructField


def infer_schema(records: list[dict[str, Any]]) -> StructType:
    """Infer Spark schema from Python records."""
    if not records:
        return StructType()

    sample = records[0]
    from pyspark.sql.types import StringType, IntegerType, FloatType, BooleanType

    type_map = {
        str: StringType(),
        int: IntegerType(),
        float: FloatType(),
        bool: BooleanType(),
    }

    fields = []
    for key, value in sample.items():
        spark_type = type_map.get(type(value), StringType())
        fields.append(StructField(key, spark_type, True))

    return StructType(fields)


def validate_schema(df: DataFrame, expected: StructType) -> list[str]:
    """Validate DataFrame schema against expected. Returns list of mismatches."""
    issues = []
    actual_fields = {f.name: f.dataType for f in df.schema.fields}
    expected_fields = {f.name: f.dataType for f in expected.fields}

    for name, dtype in expected_fields.items():
        if name not in actual_fields:
            issues.append(f"Missing column: {name}")
        elif actual_fields[name] != dtype:
            issues.append(f"Type mismatch for '{name}': expected {dtype}, got {actual_fields[name]}")

    return issues


def merge_schemas(schemas: list[StructType]) -> StructType:
    """Merge multiple schemas, taking the superset of all fields."""
    merged = {}
    for schema in schemas:
        for field in schema.fields:
            if field.name not in merged:
                merged[field.name] = field
    return StructType(list(merged.values()))
