"""Extract data from Apache Hudi tables using Daft.

Supports reading from Hudi table URIs (local, S3, GCS). Note that Daft
currently only supports read operations for Hudi (no write support).
"""

import logging

import daft
from daft import DataFrame
from daft.io import IOConfig

logger = logging.getLogger(__name__)


class HudiExtractor:
    """Reads data from Apache Hudi tables into Daft DataFrames.

    Args:
        io_config: Optional default IOConfig for cloud storage access.

    Examples:
        >>> extractor = HudiExtractor()
        >>> df = extractor.read("s3://my-bucket/hudi-table/")
    """

    def __init__(self, io_config: IOConfig | None = None) -> None:
        self.io_config = io_config

    def read(
        self,
        table_uri: str,
        io_config: IOConfig | None = None,
    ) -> DataFrame:
        """Read a Hudi table into a Daft DataFrame.

        Args:
            table_uri: URI to the Hudi table (local path, s3://, gs://).
            io_config: Optional IOConfig override for this read operation.

        Returns:
            A lazy Daft DataFrame backed by the Hudi table scan.
        """
        effective_io_config = io_config or self.io_config
        logger.info("Reading Hudi table '%s'", table_uri)
        return daft.read_hudi(table_uri, io_config=effective_io_config)
