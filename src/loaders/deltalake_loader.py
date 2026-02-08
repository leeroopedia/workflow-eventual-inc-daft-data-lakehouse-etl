"""Load data into Delta Lake tables using Daft.

Supports atomic append, overwrite, error, and ignore write modes with
optional partition columns and schema evolution.
"""

import logging
from typing import Literal

from daft import DataFrame
from daft.io import IOConfig

logger = logging.getLogger(__name__)


class DeltaLakeLoader:
    """Writes Daft DataFrames to Delta Lake tables.

    Args:
        io_config: Optional default IOConfig for cloud storage access.

    Examples:
        >>> loader = DeltaLakeLoader()
        >>> metadata_df = loader.write(df, "s3://my-bucket/delta-table/", mode="append")
    """

    def __init__(self, io_config: IOConfig | None = None) -> None:
        self.io_config = io_config

    def write(
        self,
        df: DataFrame,
        table_uri: str,
        mode: Literal["append", "overwrite", "error", "ignore"] = "append",
        partition_cols: list[str] | None = None,
        schema_mode: Literal["merge", "overwrite"] | None = None,
        io_config: IOConfig | None = None,
    ) -> DataFrame:
        """Write a DataFrame to a Delta Lake table.

        Args:
            df: DataFrame to write.
            table_uri: URI to the Delta Lake table.
            mode: Write mode - "append", "overwrite", "error" (fail if exists),
                or "ignore" (skip if exists).
            partition_cols: Optional columns for Hive-style partitioning.
            schema_mode: Optional schema evolution mode ("merge" or "overwrite").
            io_config: Optional IOConfig override for this write operation.

        Returns:
            A DataFrame containing write operation metadata.
        """
        effective_io_config = io_config or self.io_config
        logger.info("Writing to Delta Lake table '%s' (mode=%s)", table_uri, mode)

        kwargs: dict = {"mode": mode}
        if partition_cols is not None:
            kwargs["partition_cols"] = partition_cols
        if schema_mode is not None:
            kwargs["schema_mode"] = schema_mode
        if effective_io_config is not None:
            kwargs["io_config"] = effective_io_config

        return df.write_deltalake(table_uri, **kwargs)
