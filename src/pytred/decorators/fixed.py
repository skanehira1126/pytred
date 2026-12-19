"""Supply declared DataHub inputs from methods on the hub instance."""

from collections.abc import Callable
from functools import wraps
import inspect
from typing import TYPE_CHECKING
from typing import TypeVar

import polars as pl

from pytred.exceptions import InvalidReturnValueError


if TYPE_CHECKING:
    from pytred.data_hub import DataHub


_Hub = TypeVar("_Hub", bound="DataHub")


def fixed_table(
    table_name: str, *, cache: bool = False
) -> Callable[[Callable[[_Hub], pl.DataFrame]], Callable[[_Hub], pl.DataFrame]]:
    """Supply a declared Root or Input by calling a method that takes only self.

    Omit the field from execute(). Validators and preparation hooks run on
    every batch, even when the raw DataFrame comes from the cache.

    Parameters
    ----------
    table_name : str
        Name of a declared Polars DataFrame input on this hub or a parent.
    cache : bool, default False
        Reuse the first raw DataFrame returned by this method on the same
        hub instance. Treat it as read-only. Direct calls share this cache.

    Returns
    -------
    Callable
        Decorator that checks the method signature and its return value.

    Raises
    ------
    TypeError
        The target is invalid or the method takes arguments besides self.
    ValueError
        Two methods target the same field, a getter shadows a reserved
        member, or the field is also passed to execute().
    InvalidReturnValueError
        The method returned something other than a Polars DataFrame.
        Invalid results are never cached.

    Examples
    --------
    >>> from typing import Annotated
    >>> import polars as pl
    >>> from pytred import DataHub
    >>> from pytred._types import Input, Root
    >>> from pytred.decorators import fixed_table, polars_table
    >>> class ByCode(DataHub):
    ...     master: Annotated[pl.DataFrame, Root(metadata=None)]
    ...     rows: Annotated[pl.DataFrame, Input(metadata=None)]
    ...
    ...     @fixed_table("master", cache=True)
    ...     def load_master(self) -> pl.DataFrame:
    ...         print("Loading codes")
    ...         return pl.DataFrame({"code": ["A", "B"]})
    ...
    ...     @polars_table(0, "code", join="left")
    ...     def totals(self, rows):
    ...         return rows.group_by("code").agg(pl.col("amount").sum())
    >>> hub = ByCode()
    >>> first = hub.execute(rows=pl.DataFrame({"code": ["A"], "amount": [5]}))
    Loading codes
    >>> second = hub.execute(rows=pl.DataFrame({"code": ["B"], "amount": [7]}))
    >>> first.sort("code").rows(), second.sort("code").rows()
    ([('A', 5), ('B', None)], [('A', None), ('B', 7)])
    """
    if not isinstance(table_name, str) or not table_name:
        raise TypeError("Specify the name of a declared Root or Input field.")

    def decorator(func):
        params = list(inspect.signature(func).parameters.values())
        if len(params) != 1 or params[0].kind not in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
        ):
            raise TypeError(f"{func.__qualname__} must accept only the instance (self).")

        @wraps(func)
        def get(instance: _Hub) -> pl.DataFrame:
            cached_table = instance._fixed_table_cache.get(table_name, None)
            if cached_table is not None:
                return cached_table

            frame = func(instance)
            if not isinstance(frame, pl.DataFrame):
                raise InvalidReturnValueError(
                    f"{func.__qualname__} must return a polars.DataFrame, got {type(frame)}."
                )
            if cache:
                instance._fixed_table_cache[table_name] = frame
            return frame

        get.__pytred_meta__ = {"meta_type": "fixed", "target": table_name, "cache": cache}
        return get

    return decorator
