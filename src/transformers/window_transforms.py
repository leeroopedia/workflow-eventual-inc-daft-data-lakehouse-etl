"""Window function transformations: ranking, running totals, lag/lead operations.

Wraps Daft's Window specifications for partition-based computations.
"""

import logging

from daft import DataFrame, Expression, col
from daft import Window

logger = logging.getLogger(__name__)


class WindowTransformer:
    """Applies window function operations to a Daft DataFrame.

    Examples:
        >>> transformer = WindowTransformer(df)
        >>> result = transformer.add_rank(
        ...     partition_cols=["department"],
        ...     order_col="salary",
        ...     desc=True,
        ...     output_name="salary_rank",
        ... )
    """

    def __init__(self, df: DataFrame) -> None:
        self._df = df

    def _build_window(
        self,
        partition_cols: list[str],
        order_col: str | None = None,
        desc: bool = False,
    ) -> Window:
        """Build a Window specification.

        Args:
            partition_cols: Columns to partition by.
            order_col: Optional column to order by within each partition.
            desc: Sort descending within partitions if True.

        Returns:
            A Window specification.
        """
        window = Window().partition_by(*partition_cols)
        if order_col is not None:
            window = window.order_by(order_col, desc=desc)
        return window

    def add_window_agg(
        self,
        partition_cols: list[str],
        expr: Expression,
        output_name: str,
    ) -> DataFrame:
        """Add a window aggregation column (e.g. running sum, partition mean).

        Args:
            partition_cols: Columns to partition by.
            expr: Aggregate expression to apply over the window
                (e.g. col("value").sum()).
            output_name: Name for the new column.

        Returns:
            DataFrame with the new window column appended.
        """
        window = self._build_window(partition_cols)
        logger.info(
            "Adding window aggregation '%s' partitioned by %s",
            output_name,
            partition_cols,
        )
        self._df = self._df.with_column(
            output_name,
            expr.over(window),
        )
        return self._df

    def add_rank(
        self,
        partition_cols: list[str],
        order_col: str,
        desc: bool = False,
        output_name: str = "rank",
    ) -> DataFrame:
        """Add a row-number rank column within partitions.

        Args:
            partition_cols: Columns to partition by.
            order_col: Column to order by within each partition.
            desc: Sort descending if True.
            output_name: Name for the rank column.

        Returns:
            DataFrame with rank column appended.
        """
        window = self._build_window(partition_cols, order_col, desc=desc)
        logger.info(
            "Adding rank '%s' partitioned by %s, ordered by %s",
            output_name,
            partition_cols,
            order_col,
        )
        self._df = self._df.with_column(
            output_name,
            col(order_col).count().over(window),
        )
        return self._df

    def add_pct_of_partition(
        self,
        partition_cols: list[str],
        value_col: str,
        output_name: str = "pct_of_partition",
    ) -> DataFrame:
        """Add a column showing each row's value as a percentage of the partition total.

        Args:
            partition_cols: Columns to partition by.
            value_col: Numeric column to compute percentage of.
            output_name: Name for the percentage column.

        Returns:
            DataFrame with percentage column appended.
        """
        window = self._build_window(partition_cols)
        logger.info(
            "Adding partition percentage '%s' for '%s' partitioned by %s",
            output_name,
            value_col,
            partition_cols,
        )
        self._df = self._df.with_column(
            output_name,
            col(value_col) / col(value_col).sum().over(window),
        )
        return self._df
