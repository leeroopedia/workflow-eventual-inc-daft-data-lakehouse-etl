"""Load data into Apache Iceberg tables using Daft.

Supports atomic append and overwrite operations with ACID guarantees.
"""

import logging
from typing import Any, Literal

import daft
from daft import DataFrame
from daft.io import IOConfig

logger = logging.getLogger(__name__)


class IcebergLoader:
    """Writes Daft DataFrames to Apache Iceberg tables.

    Args:
        catalog_name: Name of the Iceberg catalog.
        catalog_properties: Properties dict for pyiceberg.catalog.load_catalog().

    Examples:
        >>> loader = IcebergLoader(
        ...     catalog_name="my_catalog",
        ...     catalog_properties={"uri": "http://localhost:8181", "type": "rest"},
        ... )
        >>> metadata_df = loader.write(df, "my_namespace.my_table", mode="append")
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

    def write(
        self,
        df: DataFrame,
        table_identifier: str,
        mode: Literal["append", "overwrite"] = "append",
        io_config: IOConfig | None = None,
    ) -> DataFrame:
        """Write a DataFrame to an Iceberg table.

        Args:
            df: DataFrame to write.
            table_identifier: Fully qualified table name (e.g. "namespace.table").
            mode: Write mode - "append" to add rows, "overwrite" to replace all data.
            io_config: Optional IOConfig for cloud storage credentials.

        Returns:
            A DataFrame containing write operation metadata (files written, row counts).
        """
        catalog = self._get_catalog()
        table = catalog.load_table(table_identifier)
        logger.info("Writing to Iceberg table '%s' (mode=%s)", table_identifier, mode)
        return df.write_iceberg(table, mode=mode)

    def verify_write(
        self,
        table_identifier: str,
        expected_min_rows: int = 1,
    ) -> int:
        """Re-read the table after writing and verify row count.

        Args:
            table_identifier: Fully qualified table name.
            expected_min_rows: Minimum expected row count.

        Returns:
            The actual row count after verification.

        Raises:
            ValueError: If the row count is below the expected minimum.
        """
        catalog = self._get_catalog()
        table = catalog.load_table(table_identifier)
        read_back = daft.read_iceberg(table)
        count = read_back.count_rows()
        logger.info("Post-write verification: %s has %d rows", table_identifier, count)

        if count < expected_min_rows:
            raise ValueError(
                f"Post-write verification failed: {table_identifier} has {count} rows, "
                f"expected at least {expected_min_rows}"
            )
        return count
