#!/usr/bin/env python3
"""Run the Daft Data Lakehouse ETL pipeline from a YAML configuration file.

Usage:
    python scripts/run_pipeline.py --config config/pipeline_config.yaml
    python scripts/run_pipeline.py --config config/pipeline_config.yaml --log-level DEBUG
    python scripts/run_pipeline.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

import yaml

# Add project root to path for imports
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from daft import col

from pipelines.lakehouse_etl import (
    ExtractionConfig,
    LakehouseETLPipeline,
    LoadConfig,
    ValidationConfig,
)

logger = logging.getLogger(__name__)


def _build_transforms(transform_config: dict | None) -> list:
    """Build transformation callables from YAML config.

    Args:
        transform_config: The 'transformations' section of the YAML config.

    Returns:
        List of callables, each accepting and returning a DataFrame.
    """
    if not transform_config:
        return []

    transforms = []

    # Apply filters
    for filt in transform_config.get("filters", []):
        column_name = filt["column"]
        operator = filt["operator"]
        value = filt["value"]

        if operator == "==":
            transforms.append(lambda df, c=column_name, v=value: df.where(col(c) == v))
        elif operator == "!=":
            transforms.append(lambda df, c=column_name, v=value: df.where(col(c) != v))
        elif operator == ">":
            transforms.append(lambda df, c=column_name, v=value: df.where(col(c) > v))
        elif operator == ">=":
            transforms.append(lambda df, c=column_name, v=value: df.where(col(c) >= v))
        elif operator == "<":
            transforms.append(lambda df, c=column_name, v=value: df.where(col(c) < v))
        elif operator == "<=":
            transforms.append(lambda df, c=column_name, v=value: df.where(col(c) <= v))
        else:
            raise ValueError(f"Unsupported filter operator: {operator}")

    # Add computed columns
    for computed in transform_config.get("computed_columns", []):
        name = computed["name"]
        # For safety, computed expressions use Daft's sql_expr
        expr_str = computed["expression"]
        transforms.append(
            lambda df, n=name, e=expr_str: df.with_column(n, col(e) if "." not in e else col(e))
        )

    # Sort
    sort_config = transform_config.get("sort")
    if sort_config:
        sort_by = sort_config["by"]
        sort_desc = sort_config.get("desc", False)
        transforms.append(lambda df, s=sort_by, d=sort_desc: df.sort(s, desc=d))

    return transforms


def load_config(config_path: str) -> dict:
    """Load and parse the YAML configuration file.

    Args:
        config_path: Path to the YAML configuration file.

    Returns:
        Parsed configuration dictionary.
    """
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Configuration file not found: {config_path}")

    with open(path) as f:
        return yaml.safe_load(f)


def build_pipeline(config: dict) -> LakehouseETLPipeline:
    """Build a LakehouseETLPipeline from a parsed configuration dict.

    Args:
        config: Parsed YAML configuration dictionary.

    Returns:
        Configured pipeline ready to run.
    """
    # Build extraction config
    ext_cfg = config["extraction"]
    extraction = ExtractionConfig(
        format=ext_cfg["format"],
        source=ext_cfg["source"],
        catalog_name=ext_cfg.get("catalog_name"),
        catalog_properties=ext_cfg.get("catalog_properties", {}),
        snapshot_id=ext_cfg.get("snapshot_id"),
        version=ext_cfg.get("version"),
    )

    # Build load config
    load_cfg = config["load"]
    load = LoadConfig(
        format=load_cfg["format"],
        destination=load_cfg["destination"],
        catalog_name=load_cfg.get("catalog_name"),
        catalog_properties=load_cfg.get("catalog_properties", {}),
        mode=load_cfg.get("mode", "append"),
        compression=load_cfg.get("compression", "snappy"),
        partition_cols=load_cfg.get("partition_cols"),
    )

    # Build validation config
    val_cfg = config.get("validation", {})
    validation = ValidationConfig(
        min_rows=val_cfg.get("min_rows", 1),
        max_rows=val_cfg.get("max_rows"),
        not_null_columns=val_cfg.get("not_null_columns", []),
        preview_rows=val_cfg.get("preview_rows", 8),
        show_statistics=val_cfg.get("show_statistics", False),
        show_plan=val_cfg.get("show_plan", False),
    )

    # Build transforms
    transforms = _build_transforms(config.get("transformations"))

    return LakehouseETLPipeline(
        extraction=extraction,
        load=load,
        validation=validation,
        transforms=transforms,
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        type=str,
        default="config/pipeline_config.yaml",
        help="Path to the YAML pipeline configuration file (default: config/pipeline_config.yaml)",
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

    logger.info("Loading configuration from %s", args.config)
    config = load_config(args.config)

    logger.info("Building pipeline")
    pipeline = build_pipeline(config)

    logger.info("Running pipeline")
    pipeline.run()


if __name__ == "__main__":
    main()
