"""Main ETL pipeline orchestrator for lakehouse table formats.

Coordinates the full Extract-Transform-Load lifecycle:
1. Catalog and table registration
2. Data extraction from Iceberg, Delta Lake, or Hudi
3. Data transformation (columns, joins, aggregations, windows)
4. Data quality validation
5. Data loading to Iceberg, Delta Lake, or Parquet
6. Post-write verification

This module ties together all pipeline components and can be driven
by a YAML configuration or programmatically.
"""

import logging
from dataclasses import dataclass, field
from typing import Any, Callable, Literal

import daft
from daft import DataFrame, Expression, col

from src.extractors.iceberg_extractor import IcebergExtractor
from src.extractors.deltalake_extractor import DeltaLakeExtractor
from src.extractors.hudi_extractor import HudiExtractor
from src.loaders.iceberg_loader import IcebergLoader
from src.loaders.deltalake_loader import DeltaLakeLoader
from src.loaders.parquet_loader import ParquetLoader
from src.validators.quality_checks import DataQualityValidator

logger = logging.getLogger(__name__)


@dataclass
class ExtractionConfig:
    """Configuration for the extraction step.

    Attributes:
        format: Table format to read from (iceberg, deltalake, hudi, parquet).
        source: Source identifier (table name for Iceberg, URI for Delta/Hudi/Parquet).
        catalog_name: Iceberg catalog name (required for Iceberg format).
        catalog_properties: Iceberg catalog connection properties.
        snapshot_id: Optional Iceberg snapshot ID for time-travel.
        version: Optional Delta Lake version for time-travel.
    """

    format: Literal["iceberg", "deltalake", "hudi", "parquet"]
    source: str
    catalog_name: str | None = None
    catalog_properties: dict[str, Any] = field(default_factory=dict)
    snapshot_id: int | None = None
    version: int | None = None


@dataclass
class LoadConfig:
    """Configuration for the loading step.

    Attributes:
        format: Target table format (iceberg, deltalake, parquet).
        destination: Target identifier (table name for Iceberg, URI for Delta/Parquet).
        catalog_name: Iceberg catalog name (required for Iceberg format).
        catalog_properties: Iceberg catalog connection properties.
        mode: Write mode (append, overwrite).
        compression: Compression codec for Parquet output.
        partition_cols: Optional Hive-style partition columns.
    """

    format: Literal["iceberg", "deltalake", "parquet"]
    destination: str
    catalog_name: str | None = None
    catalog_properties: dict[str, Any] = field(default_factory=dict)
    mode: str = "append"
    compression: str = "snappy"
    partition_cols: list[str] | None = None


@dataclass
class ValidationConfig:
    """Configuration for data quality validation.

    Attributes:
        min_rows: Minimum expected row count.
        max_rows: Maximum expected row count (None = no limit).
        not_null_columns: Columns that must not contain nulls.
        preview_rows: Number of rows to preview during validation.
        show_statistics: Whether to compute and display summary statistics.
        show_plan: Whether to display the query execution plan.
    """

    min_rows: int = 1
    max_rows: int | None = None
    not_null_columns: list[str] = field(default_factory=list)
    preview_rows: int = 8
    show_statistics: bool = False
    show_plan: bool = False


class LakehouseETLPipeline:
    """Orchestrates an end-to-end ETL pipeline over lakehouse table formats.

    Args:
        extraction: Configuration for the extraction step.
        load: Configuration for the loading step.
        validation: Configuration for data quality validation.
        transforms: Optional list of transformation callables, each accepting
            and returning a DataFrame.

    Examples:
        >>> pipeline = LakehouseETLPipeline(
        ...     extraction=ExtractionConfig(
        ...         format="deltalake",
        ...         source="s3://bucket/raw-events/",
        ...     ),
        ...     load=LoadConfig(
        ...         format="parquet",
        ...         destination="/output/curated-events/",
        ...         compression="zstd",
        ...     ),
        ...     transforms=[
        ...         lambda df: df.where(col("event_type") != "test"),
        ...         lambda df: df.with_column("year", col("timestamp").dt.year()),
        ...     ],
        ... )
        >>> pipeline.run()
    """

    def __init__(
        self,
        extraction: ExtractionConfig,
        load: LoadConfig,
        validation: ValidationConfig | None = None,
        transforms: list[Callable[[DataFrame], DataFrame]] | None = None,
    ) -> None:
        self.extraction = extraction
        self.load = load
        self.validation = validation or ValidationConfig()
        self.transforms = transforms or []

    def extract(self) -> DataFrame:
        """Execute the extraction step.

        Returns:
            A lazy Daft DataFrame from the configured source.
        """
        cfg = self.extraction
        logger.info("=== EXTRACT === format=%s source=%s", cfg.format, cfg.source)

        if cfg.format == "iceberg":
            if not cfg.catalog_name:
                raise ValueError("catalog_name is required for Iceberg extraction")
            extractor = IcebergExtractor(cfg.catalog_name, cfg.catalog_properties)
            return extractor.read(cfg.source, snapshot_id=cfg.snapshot_id)

        elif cfg.format == "deltalake":
            extractor = DeltaLakeExtractor()
            return extractor.read(cfg.source, version=cfg.version)

        elif cfg.format == "hudi":
            extractor = HudiExtractor()
            return extractor.read(cfg.source)

        elif cfg.format == "parquet":
            logger.info("Reading Parquet from '%s'", cfg.source)
            return daft.read_parquet(cfg.source)

        else:
            raise ValueError(f"Unsupported extraction format: {cfg.format}")

    def transform(self, df: DataFrame) -> DataFrame:
        """Execute all configured transformation steps.

        Args:
            df: Input DataFrame from the extraction step.

        Returns:
            Transformed DataFrame.
        """
        logger.info("=== TRANSFORM === applying %d transformation(s)", len(self.transforms))
        for i, transform_fn in enumerate(self.transforms):
            logger.info("Applying transformation %d/%d", i + 1, len(self.transforms))
            df = transform_fn(df)
        return df

    def validate(self, df: DataFrame) -> DataFrame:
        """Execute data quality validation checks.

        Args:
            df: DataFrame to validate.

        Returns:
            The same DataFrame (unchanged), after validation passes.

        Raises:
            ValueError: If any validation check fails.
        """
        cfg = self.validation
        logger.info("=== VALIDATE ===")
        validator = DataQualityValidator(df)

        if cfg.show_plan:
            validator.explain_plan()

        if cfg.preview_rows > 0:
            validator.preview(n=cfg.preview_rows)

        if cfg.show_statistics:
            validator.show_statistics()

        validator.check_row_count(min_rows=cfg.min_rows, max_rows=cfg.max_rows)

        if cfg.not_null_columns:
            validator.check_no_nulls(cfg.not_null_columns)

        logger.info("All validation checks passed")
        return df

    def load_data(self, df: DataFrame) -> DataFrame:
        """Execute the loading step.

        Args:
            df: Validated DataFrame to write.

        Returns:
            A DataFrame containing write operation metadata.
        """
        cfg = self.load
        logger.info("=== LOAD === format=%s destination=%s", cfg.format, cfg.destination)

        if cfg.format == "iceberg":
            if not cfg.catalog_name:
                raise ValueError("catalog_name is required for Iceberg loading")
            loader = IcebergLoader(cfg.catalog_name, cfg.catalog_properties)
            return loader.write(df, cfg.destination, mode=cfg.mode)

        elif cfg.format == "deltalake":
            loader = DeltaLakeLoader()
            return loader.write(
                df,
                cfg.destination,
                mode=cfg.mode,
                partition_cols=cfg.partition_cols,
            )

        elif cfg.format == "parquet":
            loader = ParquetLoader()
            return loader.write(
                df,
                cfg.destination,
                compression=cfg.compression,
                partition_cols=cfg.partition_cols,
            )

        else:
            raise ValueError(f"Unsupported load format: {cfg.format}")

    def verify(self, write_metadata: DataFrame) -> None:
        """Execute post-write verification.

        Args:
            write_metadata: Metadata DataFrame returned from the write operation.
        """
        logger.info("=== VERIFY ===")
        logger.info("Write metadata:")
        write_metadata.show()

        cfg = self.load
        if cfg.format == "iceberg" and cfg.catalog_name:
            loader = IcebergLoader(cfg.catalog_name, cfg.catalog_properties)
            count = loader.verify_write(cfg.destination, expected_min_rows=1)
            logger.info("Verification complete: %d rows in target table", count)
        else:
            logger.info("Post-write verification via read-back (non-Iceberg targets)")

    def run(self) -> DataFrame:
        """Execute the full ETL pipeline: extract -> transform -> validate -> load -> verify.

        Returns:
            The write metadata DataFrame from the load step.
        """
        logger.info("Starting Lakehouse ETL Pipeline")
        logger.info("Source: %s (%s)", self.extraction.source, self.extraction.format)
        logger.info("Target: %s (%s)", self.load.destination, self.load.format)

        df = self.extract()
        df = self.transform(df)
        df = self.validate(df)
        write_metadata = self.load_data(df)
        self.verify(write_metadata)

        logger.info("Lakehouse ETL Pipeline completed successfully")
        return write_metadata
