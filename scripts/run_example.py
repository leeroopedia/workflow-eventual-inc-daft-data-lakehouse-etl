#!/usr/bin/env python3
"""Run a self-contained example of the Daft Data Lakehouse ETL pipeline.

This script generates sample data, runs the full ETL pipeline, and writes
results to a local Parquet directory. No external catalog or cloud storage
is required.

Usage:
    python scripts/run_example.py
    python scripts/run_example.py --output-dir /tmp/etl_output
    python scripts/run_example.py --help
"""

import argparse
import logging
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import daft
from daft import col

from pipelines.lakehouse_etl import (
    ExtractionConfig,
    LakehouseETLPipeline,
    LoadConfig,
    ValidationConfig,
)

logger = logging.getLogger(__name__)


def generate_sample_data(output_path: str) -> str:
    """Generate sample sales event data as a Parquet file.

    Args:
        output_path: Directory to write the sample Parquet file.

    Returns:
        Path to the generated Parquet file directory.
    """
    logger.info("Generating sample sales data")

    data = {
        "order_id": list(range(1, 101)),
        "customer_id": [f"C{(i % 20) + 1:03d}" for i in range(100)],
        "product": ["Widget A", "Widget B", "Gadget X", "Gadget Y", "Gizmo Z"] * 20,
        "category": ["Widgets", "Widgets", "Gadgets", "Gadgets", "Gizmos"] * 20,
        "quantity": [(i % 5) + 1 for i in range(100)],
        "price": [9.99, 14.99, 29.99, 49.99, 99.99] * 20,
        "region": ["US-East", "US-West", "EU", "APAC", "US-East"] * 20,
        "status": ["completed"] * 90 + ["deleted"] * 5 + ["pending"] * 5,
    }

    df = daft.from_pydict(data)
    sample_path = str(Path(output_path) / "raw_sales")
    df.write_parquet(sample_path, write_mode="overwrite")
    logger.info("Sample data written to %s", sample_path)
    return sample_path


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default=None,
        help="Output directory for pipeline results (default: auto-generated temp dir)",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging level (default: INFO)",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    # Set up directories
    if args.output_dir:
        base_dir = args.output_dir
        Path(base_dir).mkdir(parents=True, exist_ok=True)
    else:
        base_dir = tempfile.mkdtemp(prefix="daft_etl_example_")

    logger.info("Working directory: %s", base_dir)

    # Step 1: Generate sample data
    raw_path = generate_sample_data(base_dir)

    # Step 2: Define transformations
    def filter_deleted(df: daft.DataFrame) -> daft.DataFrame:
        """Remove deleted records."""
        return df.where(col("status") != "deleted")

    def add_total_amount(df: daft.DataFrame) -> daft.DataFrame:
        """Compute total_amount = price * quantity."""
        return df.with_column("total_amount", col("price") * col("quantity"))

    def sort_by_order(df: daft.DataFrame) -> daft.DataFrame:
        """Sort by order_id ascending."""
        return df.sort("order_id")

    # Step 3: Build and run the pipeline
    output_path = str(Path(base_dir) / "curated_sales")

    pipeline = LakehouseETLPipeline(
        extraction=ExtractionConfig(
            format="parquet",
            source=raw_path,
        ),
        load=LoadConfig(
            format="parquet",
            destination=output_path,
            mode="overwrite",
            compression="snappy",
        ),
        validation=ValidationConfig(
            min_rows=1,
            not_null_columns=["order_id", "customer_id"],
            preview_rows=5,
            show_statistics=True,
        ),
        transforms=[
            filter_deleted,
            add_total_amount,
            sort_by_order,
        ],
    )

    write_metadata = pipeline.run()

    # Step 4: Show results
    logger.info("\n=== Pipeline Results ===")
    logger.info("Output location: %s", output_path)

    result = daft.read_parquet(output_path)
    logger.info("Output row count: %d", result.count_rows())
    logger.info("Output sample:")
    result.show(10)


if __name__ == "__main__":
    main()
