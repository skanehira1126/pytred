from __future__ import annotations

from collections.abc import Callable
from collections.abc import Sequence
from functools import partial
from functools import wraps
from logging import getLogger
from typing import ParamSpec
from typing import TypeVar
from typing import overload

import polars as pl

from pytred._types import PolarsJoinMethod
from pytred._types import validate_polars_join
from pytred.exceptions import DuplicatedError
from pytred.exceptions import InvalidReturnValueError
from pytred.metadata import TableMetadata


P = ParamSpec("P")
Frame = TypeVar("Frame", bound=pl.DataFrame)


logger = getLogger(__name__)


def _polars_manual_table(order: int, *keys: str) -> tuple[int, tuple[str, ...]]:
    if not isinstance(order, int) or order < 0:
        raise ValueError("order must be a non-negative integer.")
    return order, keys


def _polars_auto_table(*keys: str) -> tuple[None, tuple[str, ...]]:
    return None, keys


def _validate_signature(keys: tuple[str, ...], join: PolarsJoinMethod | None):
    validate_polars_join(join)
    if (join is None or join in ["cross"]) and (len(keys) >= 1 and keys[0] is not None):
        raise ValueError("When 'join' is None or 'cross', keys must be empty.")
    if (join is not None and join not in ["cross"]) and (len(keys) == 0 or keys[0] is None):
        raise ValueError(f"When 'join' is {join}, keys must not be empty.")


def _set_table_metadata_to_function(
    wrapper,
    order: int | None,
    join: PolarsJoinMethod | None,
    keys: tuple[str, ...],
    is_optional: bool,
    is_validate_unique: bool,
    metadata: TableMetadata | None = None,
):
    wrapper.__pytred_meta__ = {
        "meta_type": "table",
        "table_process_order": order,
        "join": join,
        "keys": None if (len(keys) == 0 or keys[0] is None) else keys,
        "is_optional": is_optional,
        "is_validate_unique": is_validate_unique,
        "metadata": metadata,
    }

    return wrapper


def _set_prepare_metadata_to_function(
    wrapper,
    target: str,
):
    wrapper.__pytred_meta__ = {
        "meta_type": "prepare",
        "target": target,
    }
    return wrapper


def _set_validate_metadata_to_function(wrapper):
    wrapper.__pytred_meta__ = {
        "meta_type": "validate",
    }

    return wrapper


def validate_table_keys(
    df: pl.DataFrame, keys: Sequence[str], is_validate_unique: bool, name: str
) -> None:
    if not set(keys).issubset(df.columns):
        raise ValueError(
            f"Expected keys not found in DataFrame columns: expected {keys}, found {df.columns}."
        )
    if is_validate_unique and len(df.unique(subset=keys)) != len(df):
        raise DuplicatedError(
            f"There are duplicate values based on the specified keys {keys} returned by {name}."
        )


@overload
def polars_table(
    order: int,
    *keys: str,
    join: PolarsJoinMethod | None = None,
    is_validate_unique: bool = True,
    is_optional: bool = False,
    metadata: TableMetadata | None = None,
) -> Callable[[Callable[P, Frame]], Callable[P, Frame]]: ...


@overload
def polars_table(
    *keys: str,
    join: PolarsJoinMethod | None = None,
    is_validate_unique: bool = True,
    is_optional: bool = False,
    metadata: TableMetadata | None = None,
) -> Callable[[Callable[P, Frame]], Callable[P, Frame]]: ...


def polars_table(
    *keys,
    order: int | None = None,
    join: PolarsJoinMethod | None = None,
    is_validate_unique: bool = True,
    is_optional: bool = False,
    metadata: TableMetadata | None = None,
) -> Callable[[Callable[P, Frame]], Callable[P, Frame]]:
    """Turn a method returning a Polars DataFrame into a pipeline step.

    Method parameter names identify input tables or earlier step results.

    Parameters
    ----------
    order : int, optional
        Non-negative execution order. Omit on any step to resolve dependencies
        for the whole hub, respecting the relative order of numbered steps.
        Use `@polars_table()` or `@polars_table("id", join="left")` to omit it.
    keys : str
        Join column names returned by the method. Omit keys for `join=None`
        and `join="cross"`; other joins require at least one key.
    join : PolarsJoinMethod or None, optional
        Join strategy for adding the result to the root. `None` keeps it as an
        intermediate table. Use `"full"` for a full outer join.
    is_validate_unique : bool, default True
        Check that the returned join keys uniquely identify rows.
    is_optional : bool, default False
        Skip this step if a dependency is missing or was skipped. Declared
        `Input` tables are still required on every run.
    metadata : TableMetadata or None, optional
        Description of the produced table; does not validate its contents.

    Returns
    -------
    Callable
        Decorator for a method returning a Polars DataFrame.

    Raises
    ------
    ValueError
        The order is not a non-negative integer, the join strategy is unknown,
        or the keys are incompatible with the join strategy.
    """
    if order is not None:
        if keys:
            raise TypeError("Pass order before the join keys or use order= without keys.")
        order, keys = _polars_manual_table(order)
    elif keys and not isinstance(keys[0], str):
        order, keys = _polars_manual_table(*keys)
    else:
        order, keys = _polars_auto_table(*keys)
    _validate_signature(keys, join)

    def decorator(func: Callable[P, Frame]) -> Callable[P, Frame]:
        """
        Wraps a data processing function, injecting additional logic to enforce metadata
        specifications such as join method and key uniqueness validation.

        Parameters
        ----------
        func : Callable[..., pl.DataFrame]
            The data processing function to be decorated. This function must return
            a polars.DataFrame.

        Returns
        -------
        Callable[..., pl.DataFrame]
            A wrapped version of the input function that, when called, performs additional checks
            and operations based on the metadata specified in the decorator.

        Raises
        ------
        InvalidReturnValueError
            If the decorated function does not return a polars.DataFrame
        DuplicatedError
            If key uniqueness validation fails.
        """
        logger.info(f"set table by {func.__name__}. keys: {keys}, join: {join}, order: {order}.")

        @wraps(func)
        def _wrapper(*args: P.args, **kwargs: P.kwargs) -> Frame:
            df = func(*args, **kwargs)
            if not isinstance(df, pl.DataFrame):
                raise InvalidReturnValueError(
                    f"{func.__name__} must be return polars.DataFrame, not {type(df)}."
                )
            if keys:
                validate_table_keys(df, keys, is_validate_unique, func.__name__)
            return df

        _set_table_metadata_to_function(
            _wrapper,
            order=order,
            join=join,
            keys=keys,
            is_optional=is_optional,
            is_validate_unique=is_validate_unique,
            metadata=metadata,
        )

        return _wrapper

    return decorator


polars_optional_table = partial(polars_table, is_optional=True)


def prepare_input(
    table_name: str,
) -> Callable[[Callable[P, pl.DataFrame]], Callable[P, pl.DataFrame]]:
    """Use the decorated method's returned DataFrame as the input named table_name.

    Method parameters name raw input tables from the current execute() call.
    Each hook may read several inputs and prepares one target. Only one hook
    per hub may prepare a given target. All hooks see the raw frames and their
    replacements are registered together, preserving each node's join settings
    and metadata.

    During execution, a non-DataFrame return value raises InvalidReturnValueError
    before any prepared replacements are registered. Empty DataFrames are valid.

    Treat the supplied DataFrames as read-only and return a new frame for
    transformations. In-place edits affect other hooks and the caller.
    For a class method, place @classmethod above @prepare_input(...).
    """

    def decorator(func: Callable[P, pl.DataFrame]) -> Callable[P, pl.DataFrame]:
        _set_prepare_metadata_to_function(
            func,
            target=table_name,
        )
        return func

    return decorator


def validate_raw_inputs(func: Callable[P, None]) -> Callable[P, None]:
    """Check raw input DataFrames before preparation and table execution.

    Name each input to check as a method parameter. Treat the supplied frames
    as read-only. Return None on success and raise an exception to stop the run.
    For a class method, place @classmethod above @validate_raw_inputs.
    """
    _set_validate_metadata_to_function(func)
    return func
