from __future__ import annotations

from collections.abc import Callable
from typing import Literal
from typing import ParamSpec

import polars as pl

from pytred._types import check_polars_join_keys as check_polars_join_keys
from pytred._types import validate_polars_join
from pytred.decorators.fixed import fixed_table as fixed_table
from pytred.decorators.polars import polars_table
from pytred.decorators.polars import validate_unique as validate_unique


P = ParamSpec("P")


def table(
    engine: Literal["polars"],
    order: int,
    *keys: str,
    join: str | None = None,
) -> Callable[[Callable[P, pl.DataFrame]], Callable[P, pl.DataFrame]]:
    """Create a table decorator for the selected backend.

    Use `polars_table` for Polars pipelines unless a backend argument is needed.

    Parameters
    ----------
    engine : Literal["polars"]
        The backend engine used for data processing. Currently, only "polars" is supported.
    order : int
        An integer specifying the execution order of the data processing function.
    keys : str
        The names of the key columns used to join data tables.
    join : str, optional
        The type of join to use when combining data tables.
        If None, it implies that no join is applied.

    Returns
    -------
    Callable
        A table decorator that allows repeated keys. Place `@validate_unique("id")`
        above this decorator to check the converted result or below it to
        check the method's original output.
    """

    if engine != "polars":
        raise ValueError("engine must be 'polars only'.")
    return polars_table(order, *keys, join=validate_polars_join(join))
