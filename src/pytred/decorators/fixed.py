"""Supply declared DataHub inputs from properties on the hub instance."""

from collections.abc import Callable
from functools import cached_property
from functools import wraps
import inspect
from typing import Self
from typing import TypeVar
from typing import overload

import polars as pl

from pytred.exceptions import InvalidReturnValueError


_Hub = TypeVar("_Hub")


def _checked_getter(func: Callable[[_Hub], pl.DataFrame]) -> Callable[[_Hub], pl.DataFrame]:
    """Check the signature at definition time and the result before it can be cached."""
    params = list(inspect.signature(func).parameters.values())
    if len(params) != 1 or params[0].kind not in (
        inspect.Parameter.POSITIONAL_ONLY,
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
    ):
        raise TypeError(f"{func.__qualname__} must accept only the instance (self).")

    @wraps(func)
    def get(instance: _Hub) -> pl.DataFrame:
        frame = func(instance)
        if not isinstance(frame, pl.DataFrame):
            raise InvalidReturnValueError(
                f"{func.__qualname__} must return a polars.DataFrame, got {type(frame)}."
            )
        return frame

    return get


class _FixedTable(property):
    """Associate a declared input with a property that reloads on each access."""

    def __init__(self, target: str, func: Callable[[_Hub], pl.DataFrame]) -> None:
        self.target = target
        super().__init__(_checked_getter(func))

    @overload
    def __get__(self, instance: None, owner: type, /) -> Self: ...

    @overload
    def __get__(self, instance: object, owner: type | None = None, /) -> pl.DataFrame: ...

    def __get__(self, instance: object, owner: type | None = None, /) -> Self | pl.DataFrame:
        """Expose the descriptor on the class and load the frame on an instance."""
        return super().__get__(instance, owner)


class _CachedFixedTable(cached_property[pl.DataFrame]):
    """Associate a declared input with a raw DataFrame cached on the hub instance."""

    def __init__(self, target: str, func: Callable[[_Hub], pl.DataFrame]) -> None:
        self.target = target
        super().__init__(_checked_getter(func))


def _validate_target(table_name: str) -> None:
    """Require a nonempty name before DataHub resolves the field declaration."""
    if not isinstance(table_name, str) or not table_name:
        raise TypeError("Specify the name of a declared Root or Input field.")


def fixed_table(table_name: str) -> Callable[[Callable[[_Hub], pl.DataFrame]], _FixedTable]:
    """Load a declared input on every call to `execute()`.

    Decorate a method that takes only `self` and returns a Polars DataFrame.
    Omit the input from `execute()`. Reading the property directly also calls
    the getter. Use `cached_fixed_table` to reuse the frame across runs.

    Parameters
    ----------
    table_name : str
        Name of a field declared as `Annotated[pl.DataFrame, Root(...)]` or
        `Annotated[pl.DataFrame, Input(...)]` on the hub or a parent class.

    Returns
    -------
    Callable
        Decorator that turns the getter into a property.

    Raises
    ------
    TypeError
        The name does not identify a declared DataFrame input or the getter
        signature differs from `(self)`.
    ValueError
        Class creation fails if a getter name conflicts with another member
        or the field already has a getter, including an inherited or cached
        getter. Passing the fixed input to `execute()` also raises this error.
    InvalidReturnValueError
        The getter returns a value other than a Polars DataFrame.

    Examples
    --------
    >>> from typing import Annotated
    >>> import polars as pl
    >>> from pytred import DataHub
    >>> from pytred._types import Root
    >>> from pytred.decorators import fixed_table
    >>> class Prices(DataHub):
    ...     prices: Annotated[pl.DataFrame, Root(metadata=None)]
    ...     price = 10
    ...
    ...     @fixed_table("prices")
    ...     def load_prices(self) -> pl.DataFrame:
    ...         return pl.DataFrame({"price": [self.price]})
    >>> hub = Prices()
    >>> hub.execute().item()
    10
    >>> hub.price = 12
    >>> hub.execute().item()
    12
    """
    _validate_target(table_name)
    return lambda func: _FixedTable(table_name, func)


def cached_fixed_table(
    table_name: str,
) -> Callable[[Callable[[_Hub], pl.DataFrame]], _CachedFixedTable]:
    """Load a declared input once per hub instance and reuse it across runs.

    Decorate a method that takes only `self` and returns a Polars DataFrame.
    Reading the property directly or calling `execute()` caches the first raw
    frame the getter returns. Treat it as read-only. Validation and preparation
    run on every batch. Use `fixed_table` to reload the input on each run.

    Parameters
    ----------
    table_name : str
        Name of a `Root` or `Input` field declared with `Annotated` on the hub
        or a parent class. Omit this field when calling `execute()`.

    Returns
    -------
    Callable
        Decorator that turns the getter into a cached property.

    Raises
    ------
    TypeError
        The name does not identify a declared DataFrame input or the getter
        signature differs from `(self)`.
    ValueError
        Class creation fails if a getter name conflicts with another member
        or the field already has a getter, including an inherited or uncached
        getter. Passing the fixed input to `execute()` also raises this error.
    InvalidReturnValueError
        The getter returns a value other than a Polars DataFrame. The invalid
        value is never cached.

    Examples
    --------
    >>> from typing import Annotated
    >>> import polars as pl
    >>> from pytred import DataHub
    >>> from pytred._types import Input, Root
    >>> from pytred.decorators import cached_fixed_table, polars_table
    >>> class ByCode(DataHub):
    ...     master: Annotated[pl.DataFrame, Root(metadata=None)]
    ...     rows: Annotated[pl.DataFrame, Input(metadata=None)]
    ...
    ...     @cached_fixed_table("master")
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
    _validate_target(table_name)
    return lambda func: _CachedFixedTable(table_name, func)


class FixedTableNamespace(dict[str, object]):
    """Reject a second assignment to a getter name while the class body runs.

    By the time `DataHub.__init_subclass__` runs, a regular namespace would
    retain only the last definition of each name.
    """

    def __setitem__(self, name: str, value: object) -> None:
        """Raise `ValueError` if either definition of a repeated name is a fixed getter."""
        if name in self:
            for member in (self[name], value):
                if isinstance(member, (_FixedTable, _CachedFixedTable)):
                    raise ValueError(
                        f"Duplicate getter {name!r} for fixed table {member.target!r}."
                    )
        super().__setitem__(name, value)


def collect_fixed_tables(hub: type) -> dict[str, str]:
    """Map input names to getter names without invoking any descriptors.

    Include inherited getters and raise `ValueError` if two getters supply
    the same input, even when they use different caching strategies.
    """
    getters: dict[str, str] = {}
    for name, member in inspect.getmembers_static(hub):
        if not isinstance(member, (_FixedTable, _CachedFixedTable)):
            continue
        if member.target in getters:
            raise ValueError(
                f"{hub.__name__} defines two fixed tables for {member.target!r}: "
                f"{getters[member.target]} and {name}."
            )
        getters[member.target] = name
    return getters
