"""Tests for the Lakehouse ETL pipeline using local Parquet data.

These tests verify the pipeline components work correctly with
in-memory and local Parquet data (no external catalogs needed).
"""

import tempfile
from pathlib import Path

import daft
from daft import col

from pipelines.lakehouse_etl import (
    ExtractionConfig,
    LakehouseETLPipeline,
    LoadConfig,
    ValidationConfig,
)
from src.transformers.column_transforms import ColumnTransformer
from src.transformers.aggregations import AggregationTransformer
from src.transformers.join_transforms import JoinTransformer
from src.validators.quality_checks import DataQualityValidator


def _create_sample_df() -> daft.DataFrame:
    """Create a sample DataFrame for testing."""
    return daft.from_pydict({
        "id": [1, 2, 3, 4, 5],
        "name": ["Alice", "Bob", "Charlie", "Diana", "Eve"],
        "category": ["A", "B", "A", "B", "A"],
        "value": [100, 200, 150, 300, 250],
        "status": ["active", "active", "deleted", "active", "active"],
    })


def test_column_transformer():
    """Test column-level transformations."""
    df = _create_sample_df()
    result = (
        ColumnTransformer(df)
        .filter(col("status") == "active")
        .add_column("double_value", col("value") * 2)
        .sort_by("value", desc=True)
        .build()
    )
    collected = result.collect()
    assert collected.count_rows() == 4  # Filtered out "deleted"


def test_aggregation_transformer():
    """Test groupby aggregation."""
    df = _create_sample_df()
    transformer = AggregationTransformer(df)
    result = transformer.groupby_agg(
        group_cols=["category"],
        agg_exprs=[
            col("value").sum().alias("total_value"),
            col("id").count().alias("count"),
        ],
    )
    collected = result.collect()
    assert collected.count_rows() == 2  # Two categories: A and B


def test_join_transformer():
    """Test DataFrame join operations."""
    left_df = daft.from_pydict({
        "id": [1, 2, 3],
        "name": ["Alice", "Bob", "Charlie"],
    })
    right_df = daft.from_pydict({
        "id": [1, 2, 4],
        "score": [95, 87, 72],
    })
    joiner = JoinTransformer(left_df)
    result = joiner.join(right_df, on="id", how="inner")
    collected = result.collect()
    assert collected.count_rows() == 2  # Only ids 1 and 2 match


def test_data_quality_validator():
    """Test data quality validation checks."""
    df = _create_sample_df()
    validator = DataQualityValidator(df)
    count = validator.check_row_count(min_rows=1, max_rows=100)
    assert count == 5


def test_full_parquet_pipeline():
    """Test the full ETL pipeline with Parquet input and output."""
    with tempfile.TemporaryDirectory() as tmpdir:
        # Create input data
        input_path = str(Path(tmpdir) / "input")
        df = _create_sample_df()
        df.write_parquet(input_path, write_mode="overwrite")

        output_path = str(Path(tmpdir) / "output")

        # Build and run pipeline
        pipeline = LakehouseETLPipeline(
            extraction=ExtractionConfig(
                format="parquet",
                source=input_path,
            ),
            load=LoadConfig(
                format="parquet",
                destination=output_path,
                mode="overwrite",
            ),
            validation=ValidationConfig(
                min_rows=1,
                preview_rows=3,
            ),
            transforms=[
                lambda df: df.where(col("status") == "active"),
                lambda df: df.with_column("value_x2", col("value") * 2),
            ],
        )

        write_metadata = pipeline.run()

        # Verify output
        result = daft.read_parquet(output_path)
        assert result.count_rows() == 4  # Filtered out "deleted" row
