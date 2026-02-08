"""Load data as Parquet files using Daft.

A versatile output format suitable for any lakehouse architecture. Supports
Hive-style partitioning, compression codecs, and append/overwrite modes.
"""

import logging
from typing import Literal

from daft import DataFrame
from daft.io import IOConfig

logger = logging.getLogger(__name__)


class ParquetLoader:
    """Writes Daft DataFrames to Parquet files.

    Args:
        io_config: Optional default IOConfig for cloud storage access.

    Examples:
        >>> loader = ParquetLoader()
        >>> metadata_df = loader.write(df, "/output/data/", compression="zstd")
    """

    def __init__(self, io_config: IOConfig | None = None) -> None:
        self.io_config = io_config

    def write(
        self,
        df: DataFrame,
        root_dir: str,
        compression: str = "snappy",
        write_mode: Literal["append", "overwrite", "overwrite-partitions"] = "append",
        partition_cols: list[str] | None = None,
        io_config: IOConfig | None = None,
    ) -> DataFrame:
        """Write a DataFrame to Parquet files.

        Args:
            df: DataFrame to write.
            root_dir: Output directory path (local, s3://, gs://).
            compression: Compression codec (snappy, gzip, zstd, lz4, none).
            write_mode: Write strategy - "append", "overwrite", or "overwrite-partitions".
            partition_cols: Optional columns for Hive-style partitioning.
            io_config: Optional IOConfig override for this write operation.

        Returns:
            A DataFrame containing the paths of written files.
        """
        effective_io_config = io_config or self.io_config
        logger.info(
            "Writing Parquet to '%s' (compression=%s, mode=%s)",
            root_dir,
            compression,
            write_mode,
        )

        kwargs: dict = {
            "compression": compression,
            "write_mode": write_mode,
        }
        if partition_cols is not None:
            kwargs["partition_cols"] = partition_cols
        if effective_io_config is not None:
            kwargs["io_config"] = effective_io_config

        return df.write_parquet(root_dir, **kwargs)
