from __future__ import annotations

from collections.abc import Callable
from collections.abc import Sequence
from contextvars import ContextVar
from functools import partial
from functools import wraps
import inspect
from logging import getLogger
from typing import ParamSpec
from typing import TypeVar
from typing import cast
from typing import overload

import polars as pl

from pytred._schema import Schema
from pytred._schema import method_schemas
from pytred._schema import method_signature
from pytred._schema import table_validator
from pytred._types import PolarsJoinMethod
from pytred._types import validate_polars_join
from pytred.exceptions import DuplicatedError
from pytred.exceptions import InvalidReturnValueError
from pytred.metadata import TableMetadata


P = ParamSpec("P")
Frame = TypeVar("Frame", bound=pl.DataFrame)


logger = getLogger(__name__)
_active_table: ContextVar[Callable | None] = ContextVar("active_table", default=None)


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
    wrapper: Callable[P, Frame],
    order: int | None,
    join: PolarsJoinMethod | None,
    keys: tuple[str, ...],
    is_optional: bool,
    metadata: TableMetadata | None = None,
) -> None:
    """Record the order, join, keys, optional flag and metadata on the table wrapper."""
    vars(wrapper)["__pytred_meta__"] = {
        "meta_type": "table",
        "table_process_order": order,
        "join": join,
        "keys": None if (len(keys) == 0 or keys[0] is None) else keys,
        "is_optional": is_optional,
        "metadata": metadata,
    }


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


def _call_with_schemas(
    method: Callable[P, Frame], schemas: dict[str, Schema], /, *args: P.args, **kwargs: P.kwargs
) -> Frame:
    """Apply ``schemas`` to the supplied arguments and result of ``method``."""
    validator = table_validator()
    location = method.__qualname__.split("<locals>.")[-1]
    bound = method_signature(method).bind(*args, **kwargs)
    bound.apply_defaults()
    for name, frame in bound.arguments.items():
        if schema := schemas.get(name):
            bound.arguments[name] = validator.validate(
                frame, schema, f"{location} argument {name!r}"
            )

    result = method(*bound.args, **bound.kwargs)
    if schema := schemas.get("return"):
        validate_table_keys(result, (), method.__name__)
        return cast(Frame, validator.validate(result, schema, f"{location} return value"))
    return result


def validate_table_keys(df: pl.DataFrame, keys: Sequence[str], name: str) -> None:
    """Check that method ``name`` returned a DataFrame ``df`` with all columns in ``keys``.

    Raise InvalidReturnValueError for other return types and ValueError for missing keys.
    """
    if not isinstance(df, pl.DataFrame):
        raise InvalidReturnValueError(f"{name} must return a Polars DataFrame, got {type(df)}.")
    if keys and not set(keys).issubset(df.columns):
        raise ValueError(
            f"Expected keys not found in DataFrame columns: expected {keys}, found {df.columns}."
        )


def validate_unique_keys(df: pl.DataFrame, keys: Sequence[str], name: str) -> None:
    """Raise DuplicatedError if the output ``df`` of ``name`` repeats a combination of ``keys``."""
    validate_table_keys(df, keys, name)
    if df.n_unique(subset=keys) != df.height:
        raise DuplicatedError(
            f"There are duplicate values based on the specified keys {keys} returned by {name}."
        )


def validate_unique(
    key: str, *other_keys: str
) -> Callable[[Callable[P, Frame]], Callable[P, Frame]]:
    """Require unique key combinations in the returned DataFrame.

    Use ``@validate_unique("id")`` or ``@validate_unique("id", "day")`` above or
    below a table decorator. The check applies to the method output, including
    intermediate tables, independently of any join. Each check runs once,
    after any return schema conversion, including on direct calls.

    Parameters
    ----------
    key : str
        First output column to check.
    other_keys : str
        Additional columns that form a composite key with the first.

    Returns
    -------
    Callable
        A decorator that preserves the method signature and returns its frame unchanged.

    Raises
    ------
    TypeError
        Provide one or more column names as strings.
    InvalidReturnValueError
        The method returned something other than a Polars DataFrame.
    ValueError
        A specified column is missing from the returned DataFrame.
    DuplicatedError
        More than one output row has the same key.
    """
    keys = (key, *other_keys)
    if not all(isinstance(column, str) for column in keys):
        raise TypeError("Use @validate_unique with output column names.")

    def decorator(func: Callable[P, Frame]) -> Callable[P, Frame]:
        """Wrap ``func`` and retain its output keys for validation after schema conversion."""
        original = inspect.unwrap(func)

        @wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> Frame:
            """Return the checked result of calling the method with ``args`` and ``kwargs``."""
            frame = func(*args, **kwargs)
            if _active_table.get() is not original:
                validate_unique_keys(frame, keys, func.__name__)
            return frame

        checks = getattr(func, "__pytred_unique_keys__", ())
        vars(wrapper)["__pytred_unique_keys__"] = (*checks, keys)
        return wrapper

    return decorator


@overload
def polars_table(
    order: int,
    *keys: str,
    join: PolarsJoinMethod | None = None,
    is_optional: bool = False,
    metadata: TableMetadata | None = None,
) -> Callable[[Callable[P, Frame]], Callable[P, Frame]]: ...


@overload
def polars_table(
    *keys: str,
    join: PolarsJoinMethod | None = None,
    is_optional: bool = False,
    metadata: TableMetadata | None = None,
) -> Callable[[Callable[P, Frame]], Callable[P, Frame]]: ...


def polars_table(
    *keys,
    order: int | None = None,
    join: PolarsJoinMethod | None = None,
    is_optional: bool = False,
    metadata: TableMetadata | None = None,
) -> Callable[[Callable[P, Frame]], Callable[P, Frame]]:
    """Turn a method returning a Polars DataFrame into a pipeline step.

    Method parameter names identify input tables or earlier step results.
    Pandera Polars ``DataFrame[Model]`` annotations validate arguments and
    return values on both direct calls and pipeline runs. Use ``pl.DataFrame``
    or omit the annotation to skip Pandera for a particular value.

    Parameters
    ----------
    order : int, optional
        Non-negative execution order. Omit on any step to resolve dependencies
        for the whole hub, respecting the relative order of numbered steps.
        Use `@polars_table()` or `@polars_table("id", join="left")` to omit it.
    keys : str
        Join column names returned by the method. Omit keys for `join=None`
        and `join="cross"`. Other joins require at least one key. Repeated
        keys are allowed. Use `@validate_unique("id")` to reject duplicates.
    join : PolarsJoinMethod or None, optional
        Join strategy for adding the result to the root. `None` keeps it as an
        intermediate table. Use `"full"` for a full outer join.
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
        """Wrap ``func`` as a table method that checks its return type and join columns."""
        logger.info(f"set table by {func.__name__}. keys: {keys}, join: {join}, order: {order}.")
        original = inspect.unwrap(func)
        inner_checks = getattr(func, "__pytred_unique_keys__", ())

        @wraps(func)
        def _wrapper(*args: P.args, **kwargs: P.kwargs) -> Frame:
            """Apply any declared schemas and check the resulting join columns."""
            # Only defer @validate_unique decorators inside this table's wrapper.
            token = _active_table.set(original)
            try:
                schemas = method_schemas(_wrapper)
                if schemas:
                    df = _call_with_schemas(func, schemas, *args, **kwargs)
                else:
                    df = func(*args, **kwargs)
            finally:
                _active_table.reset(token)
            validate_table_keys(df, keys, func.__name__)
            for columns in inner_checks:
                validate_unique_keys(df, columns, func.__name__)
            return df

        _set_table_metadata_to_function(
            _wrapper,
            order=order,
            join=join,
            keys=keys,
            is_optional=is_optional,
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
