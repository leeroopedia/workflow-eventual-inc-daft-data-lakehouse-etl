"""Column-level transformations: adding, renaming, casting, and filtering columns.

Wraps Daft's with_column(), select(), where(), sort(), and related DataFrame
operations into reusable transformation patterns.
"""

import logging
from typing import Any

from daft import DataFrame, Expression, col

logger = logging.getLogger(__name__)


class ColumnTransformer:
    """Applies column-level transformations to a Daft DataFrame.

    This class provides a fluent interface for common column operations.

    Examples:
        >>> transformer = ColumnTransformer(df)
        >>> result = (
        ...     transformer
        ...     .add_column("total", col("price") * col("quantity"))
        ...     .filter(col("total") > 100)
        ...     .sort_by("total", desc=True)
        ...     .build()
        ... )
    """

    def __init__(self, df: DataFrame) -> None:
        self._df = df

    def add_column(self, name: str, expr: Expression) -> "ColumnTransformer":
        """Add a new computed column to the DataFrame.

        Args:
            name: Name for the new column.
            expr: Daft Expression computing the column's values.

        Returns:
            Self for method chaining.
        """
        logger.debug("Adding column '%s'", name)
        self._df = self._df.with_column(name, expr)
        return self

    def select_columns(self, *columns: str) -> "ColumnTransformer":
        """Select specific columns from the DataFrame.

        Args:
            *columns: Column names to keep.

        Returns:
            Self for method chaining.
        """
        logger.debug("Selecting columns: %s", columns)
        self._df = self._df.select(*[col(c) for c in columns])
        return self

    def filter(self, predicate: Expression) -> "ColumnTransformer":
        """Filter rows matching a predicate expression.

        Args:
            predicate: Boolean Expression to filter rows.

        Returns:
            Self for method chaining.
        """
        logger.debug("Applying filter predicate")
        self._df = self._df.where(predicate)
        return self

    def cast_column(self, column_name: str, dtype: Any) -> "ColumnTransformer":
        """Cast a column to a different data type.

        Args:
            column_name: Column to cast.
            dtype: Target Daft DataType.

        Returns:
            Self for method chaining.
        """
        logger.debug("Casting column '%s' to %s", column_name, dtype)
        self._df = self._df.with_column(column_name, col(column_name).cast(dtype))
        return self

    def sort_by(
        self,
        by: str | list[str],
        desc: bool | list[bool] = False,
    ) -> "ColumnTransformer":
        """Sort the DataFrame by one or more columns.

        Args:
            by: Column name(s) to sort by.
            desc: Sort descending if True. Can be a list matching each column.

        Returns:
            Self for method chaining.
        """
        logger.debug("Sorting by %s (desc=%s)", by, desc)
        self._df = self._df.sort(by, desc=desc)
        return self

    def drop_duplicates(self, *columns: str) -> "ColumnTransformer":
        """Remove duplicate rows based on specified columns.

        Args:
            *columns: Columns to consider for deduplication. If empty,
                uses all columns.

        Returns:
            Self for method chaining.
        """
        logger.debug("Dropping duplicates on %s", columns if columns else "all columns")
        if columns:
            self._df = self._df.distinct(*[col(c) for c in columns])
        else:
            self._df = self._df.distinct()
        return self

    def build(self) -> DataFrame:
        """Return the transformed DataFrame.

        Returns:
            The DataFrame with all transformations applied.
        """
        return self._df
