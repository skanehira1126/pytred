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


class fixed_table(property):
    """Supply a fresh input each time the hub runs.

    Decorate a method taking only self. Annotate its return with
    ``Annotated[pl.DataFrame, Root(...)]`` or ``Annotated[pl.DataFrame, Input(...)]``.
    The method name is the input name. Direct attribute access also calls the getter.
    """

    def __init__(self, func: Callable[[_Hub], pl.DataFrame]) -> None:
        self.func = _checked_getter(func)
        super().__init__(self.func)

    @overload
    def __get__(self, instance: None, owner: type, /) -> Self: ...

    @overload
    def __get__(self, instance: object, owner: type | None = None, /) -> pl.DataFrame: ...

    def __get__(self, instance: object, owner: type | None = None, /) -> Self | pl.DataFrame:
        return super().__get__(instance, owner)


class cached_fixed_table(cached_property[pl.DataFrame]):
    """Supply a fixed input once per hub instance.

    Use the same return annotation as ``fixed_table``. The first successful
    access caches the raw DataFrame. Validators and prepare hooks still run
    on each execution. Treat the cached frame as read-only.
    """

    def __init__(self, func: Callable[[_Hub], pl.DataFrame]) -> None:
        super().__init__(_checked_getter(func))
