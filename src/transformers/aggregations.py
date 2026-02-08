"""Aggregation transformations: groupby, global aggregations, and summary statistics.

Wraps Daft's groupby().agg() pattern for building aggregation pipelines.
"""

import logging

from daft import DataFrame, Expression, col

logger = logging.getLogger(__name__)


class AggregationTransformer:
    """Applies aggregation operations to a Daft DataFrame.

    Examples:
        >>> transformer = AggregationTransformer(df)
        >>> result = transformer.groupby_agg(
        ...     group_cols=["category", "region"],
        ...     agg_exprs=[
        ...         col("revenue").sum().alias("total_revenue"),
        ...         col("order_id").count().alias("order_count"),
        ...         col("revenue").mean().alias("avg_revenue"),
        ...     ],
        ... )
    """

    def __init__(self, df: DataFrame) -> None:
        self._df = df

    def groupby_agg(
        self,
        group_cols: list[str],
        agg_exprs: list[Expression],
    ) -> DataFrame:
        """Group by columns and apply aggregate expressions.

        Args:
            group_cols: Column names to group by.
            agg_exprs: List of aggregate Expressions (e.g. col("x").sum().alias("total")).

        Returns:
            Aggregated DataFrame.
        """
        logger.info("Grouping by %s with %d aggregate expressions", group_cols, len(agg_exprs))
        return self._df.groupby(*[col(c) for c in group_cols]).agg(*agg_exprs)

    def global_agg(self, agg_exprs: list[Expression]) -> DataFrame:
        """Apply global aggregations (no groupby).

        Args:
            agg_exprs: List of aggregate Expressions.

        Returns:
            Single-row DataFrame with aggregated values.
        """
        logger.info("Applying %d global aggregations", len(agg_exprs))
        return self._df.agg(*agg_exprs)
