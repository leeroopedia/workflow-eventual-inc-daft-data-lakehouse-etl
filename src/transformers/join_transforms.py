"""Join transformations: inner, left, right, outer, anti, and semi joins.

Wraps Daft's DataFrame.join() with support for different join strategies
(hash, sort-merge, broadcast).
"""

import logging
from typing import Literal

from daft import DataFrame

logger = logging.getLogger(__name__)


class JoinTransformer:
    """Joins two Daft DataFrames together.

    Examples:
        >>> joiner = JoinTransformer(orders_df)
        >>> enriched = joiner.join(
        ...     customers_df,
        ...     on="customer_id",
        ...     how="left",
        ... )
    """

    def __init__(self, left_df: DataFrame) -> None:
        self._left_df = left_df

    def join(
        self,
        right_df: DataFrame,
        on: str | list[str] | None = None,
        left_on: str | list[str] | None = None,
        right_on: str | list[str] | None = None,
        how: Literal["inner", "left", "right", "outer", "anti", "semi"] = "inner",
        strategy: Literal["hash", "sort_merge", "broadcast"] | None = None,
        suffix: str | None = None,
    ) -> DataFrame:
        """Join with another DataFrame.

        Args:
            right_df: The right DataFrame to join with.
            on: Column name(s) to join on (when both sides share the same name).
            left_on: Column name(s) from the left DataFrame.
            right_on: Column name(s) from the right DataFrame.
            how: Join type - inner, left, right, outer, anti, or semi.
            strategy: Optional join strategy hint (hash, sort_merge, broadcast).
            suffix: Suffix for duplicate column names from the right side.

        Returns:
            Joined DataFrame.
        """
        join_desc = f"{how} join"
        if on:
            join_desc += f" on {on}"
        elif left_on and right_on:
            join_desc += f" on {left_on} = {right_on}"
        logger.info("Performing %s", join_desc)

        kwargs: dict = {"how": how}
        if on is not None:
            kwargs["on"] = on
        if left_on is not None:
            kwargs["left_on"] = left_on
        if right_on is not None:
            kwargs["right_on"] = right_on
        if strategy is not None:
            kwargs["strategy"] = strategy
        if suffix is not None:
            kwargs["suffix"] = suffix

        return self._left_df.join(right_df, **kwargs)
