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
    def __init__(self, target: str, func: Callable[[_Hub], pl.DataFrame]) -> None:
        self.target = target
        super().__init__(_checked_getter(func))

    @overload
    def __get__(self, instance: None, owner: type, /) -> Self: ...

    @overload
    def __get__(self, instance: object, owner: type | None = None, /) -> pl.DataFrame: ...

    def __get__(self, instance: object, owner: type | None = None, /) -> Self | pl.DataFrame:
        return super().__get__(instance, owner)


class _CachedFixedTable(cached_property[pl.DataFrame]):
    def __init__(self, target: str, func: Callable[[_Hub], pl.DataFrame]) -> None:
        self.target = target
        super().__init__(_checked_getter(func))


def _validate_target(table_name: str) -> None:
    if not isinstance(table_name, str) or not table_name:
        raise TypeError("Specify the name of a declared Root or Input field.")


def fixed_table(table_name: str) -> Callable[[Callable[[_Hub], pl.DataFrame]], _FixedTable]:
    """Supply a fresh DataFrame for a declared input on each run.

    Pass the name of a field declared with ``Root`` or ``Input``. Decorate
    a method taking only self. Each input can have one fixed table getter.
    Direct access to the decorated property also calls the getter.
    """
    _validate_target(table_name)
    return lambda func: _FixedTable(table_name, func)


def cached_fixed_table(
    table_name: str,
) -> Callable[[Callable[[_Hub], pl.DataFrame]], _CachedFixedTable]:
    """Supply a declared input once per hub instance.

    Pass the field name as for ``fixed_table``. The first successful
    access caches the raw DataFrame. Validators and prepare hooks still run
    on each execution. Treat the cached frame as read-only.
    """
    _validate_target(table_name)
    return lambda func: _CachedFixedTable(table_name, func)


class FixedTableNamespace(dict[str, object]):
    """Catch overwritten getters before Python discards the first definition."""

    def __setitem__(self, name: str, value: object) -> None:
        if name in self:
            for member in (self[name], value):
                if isinstance(member, (_FixedTable, _CachedFixedTable)):
                    raise ValueError(
                        f"Duplicate getter {name!r} for fixed table {member.target!r}."
                    )
        super().__setitem__(name, value)


def collect_fixed_tables(hub: type) -> dict[str, str]:
    """Map input names to getter names without loading any tables."""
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
