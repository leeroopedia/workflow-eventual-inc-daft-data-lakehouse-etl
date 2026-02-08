"""Extract data from Delta Lake tables using Daft.

Supports reading from Delta Lake URIs (local, S3, GCS, Azure) with
version-based time travel and deletion vector handling.
"""

import logging
from datetime import datetime
from typing import Union

import daft
from daft import DataFrame
from daft.io import IOConfig

logger = logging.getLogger(__name__)


class DeltaLakeExtractor:
    """Reads data from Delta Lake tables into Daft DataFrames.

    Args:
        io_config: Optional default IOConfig for cloud storage access.

    Examples:
        >>> extractor = DeltaLakeExtractor()
        >>> df = extractor.read("s3://my-bucket/delta-table/")
        >>> df = extractor.read("/local/path/to/delta-table")
    """

    def __init__(self, io_config: IOConfig | None = None) -> None:
        self.io_config = io_config

    def read(
        self,
        table_uri: str,
        version: Union[int, str, datetime, None] = None,
        io_config: IOConfig | None = None,
        ignore_deletion_vectors: bool = False,
    ) -> DataFrame:
        """Read a Delta Lake table into a Daft DataFrame.

        Args:
            table_uri: URI to the Delta Lake table (local path, s3://, gs://, az://).
            version: Optional version number (int), timestamp string (RFC 3339), or
                datetime for time-travel. Reads latest version if None.
            io_config: Optional IOConfig override for this read operation.
            ignore_deletion_vectors: Skip deletion vector checks if True.

        Returns:
            A lazy Daft DataFrame backed by the Delta Lake table scan.
        """
        effective_io_config = io_config or self.io_config
        logger.info(
            "Reading Delta Lake table '%s'%s",
            table_uri,
            f" at version {version}" if version is not None else "",
        )
        return daft.read_deltalake(
            table_uri,
            version=version,
            io_config=effective_io_config,
            ignore_deletion_vectors=ignore_deletion_vectors,
        )
