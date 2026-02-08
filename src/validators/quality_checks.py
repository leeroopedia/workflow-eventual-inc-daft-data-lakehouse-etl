"""Data quality validation: row counts, null checks, statistical profiling, and schema verification.

Provides pre-write and post-write validation to ensure data integrity
throughout the ETL pipeline.
"""

import logging

from daft import DataFrame, col

logger = logging.getLogger(__name__)


class DataQualityValidator:
    """Validates data quality of a Daft DataFrame.

    Examples:
        >>> validator = DataQualityValidator(df)
        >>> validator.check_row_count(min_rows=1000)
        >>> validator.preview(n=5)
        >>> validator.show_statistics()
        >>> validator.explain_plan()
    """

    def __init__(self, df: DataFrame) -> None:
        self._df = df

    def check_row_count(self, min_rows: int = 1, max_rows: int | None = None) -> int:
        """Verify the DataFrame has an expected number of rows.

        Args:
            min_rows: Minimum acceptable row count.
            max_rows: Maximum acceptable row count (None for no upper bound).

        Returns:
            The actual row count.

        Raises:
            ValueError: If row count is outside the acceptable range.
        """
        count = self._df.count_rows()
        logger.info("Row count: %d", count)

        if count < min_rows:
            raise ValueError(
                f"Row count {count} is below minimum threshold {min_rows}"
            )
        if max_rows is not None and count > max_rows:
            raise ValueError(
                f"Row count {count} exceeds maximum threshold {max_rows}"
            )
        return count

    def check_no_nulls(self, columns: list[str]) -> None:
        """Verify that specified columns contain no null values.

        Args:
            columns: Column names that must not contain nulls.

        Raises:
            ValueError: If any specified column contains null values.
        """
        for column_name in columns:
            null_count_df = self._df.where(col(column_name).is_null()).count_rows()
            if null_count_df > 0:
                raise ValueError(
                    f"Column '{column_name}' contains {null_count_df} null values"
                )
            logger.info("Column '%s' has no nulls", column_name)

    def preview(self, n: int = 8) -> None:
        """Display a sample of the DataFrame for visual inspection.

        Args:
            n: Number of rows to display.
        """
        logger.info("Previewing %d rows", n)
        self._df.show(n)

    def show_statistics(self) -> DataFrame:
        """Compute and display summary statistics for all columns.

        Returns:
            A DataFrame with summary statistics (count, mean, min, max, etc.).
        """
        logger.info("Computing summary statistics")
        stats = self._df.describe()
        stats.show()
        return stats

    def explain_plan(self, show_all: bool = False) -> None:
        """Display the query execution plan for debugging and optimization.

        Args:
            show_all: If True, show optimized and physical plans in addition
                to the logical plan.
        """
        logger.info("Displaying query plan (show_all=%s)", show_all)
        self._df.explain(show_all=show_all)
