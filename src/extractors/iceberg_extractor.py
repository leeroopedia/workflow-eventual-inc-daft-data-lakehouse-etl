"""Extract data from Apache Iceberg tables using Daft.

Supports reading from PyIceberg catalogs (REST, Glue, Hive, SQL) with
partition pruning and time-travel via snapshot IDs.
"""

import logging
from typing import Any

import daft
from daft import DataFrame
from daft.io import IOConfig

logger = logging.getLogger(__name__)


class IcebergExtractor:
    """Reads data from Apache Iceberg tables into Daft DataFrames.

    Args:
        catalog_name: Name of the Iceberg catalog.
        catalog_properties: Properties dict for pyiceberg.catalog.load_catalog().

    Examples:
        >>> extractor = IcebergExtractor(
        ...     catalog_name="my_catalog",
        ...     catalog_properties={"uri": "http://localhost:8181", "type": "rest"},
        ... )
        >>> df = extractor.read("my_namespace.my_table")
    """

    def __init__(self, catalog_name: str, catalog_properties: dict[str, Any]) -> None:
        self.catalog_name = catalog_name
        self.catalog_properties = catalog_properties
        self._catalog = None

    def _get_catalog(self) -> Any:
        """Lazily load the PyIceberg catalog."""
        if self._catalog is None:
            from pyiceberg.catalog import load_catalog

            logger.info("Loading Iceberg catalog '%s'", self.catalog_name)
            self._catalog = load_catalog(self.catalog_name, **self.catalog_properties)
        return self._catalog

    def read(
        self,
        table_identifier: str,
        snapshot_id: int | None = None,
        io_config: IOConfig | None = None,
    ) -> DataFrame:
        """Read an Iceberg table into a Daft DataFrame.

        Args:
            table_identifier: Fully qualified table name (e.g. "namespace.table").
            snapshot_id: Optional snapshot ID for time-travel queries.
            io_config: Optional IOConfig for cloud storage credentials.

        Returns:
            A lazy Daft DataFrame backed by the Iceberg table scan.
        """
        catalog = self._get_catalog()
        table = catalog.load_table(table_identifier)
        logger.info(
            "Reading Iceberg table '%s'%s",
            table_identifier,
            f" at snapshot {snapshot_id}" if snapshot_id else "",
        )
        return daft.read_iceberg(table, snapshot_id=snapshot_id, io_config=io_config)

    def read_from_metadata(
        self,
        metadata_path: str,
        snapshot_id: int | None = None,
        io_config: IOConfig | None = None,
    ) -> DataFrame:
        """Read an Iceberg table directly from a metadata file path.

        Args:
            metadata_path: Path to Iceberg metadata.json (supports s3://, gs://).
            snapshot_id: Optional snapshot ID for time-travel queries.
            io_config: Optional IOConfig for cloud storage credentials.

        Returns:
            A lazy Daft DataFrame backed by the Iceberg table scan.
        """
        logger.info("Reading Iceberg table from metadata: %s", metadata_path)
        return daft.read_iceberg(metadata_path, snapshot_id=snapshot_id, io_config=io_config)
