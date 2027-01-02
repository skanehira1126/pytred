from __future__ import annotations

from collections.abc import Callable
from collections.abc import Sequence
from functools import partial
from functools import wraps
import inspect
from logging import getLogger
from typing import ParamSpec
from typing import TypeVar
from typing import overload

from pandera.errors import SchemaError
from pandera.errors import SchemaErrors
import pandera.polars as pa
import polars as pl

from pytred._schema import frame_schema
from pytred._schema import method_annotations
from pytred._types import PolarsJoinMethod
from pytred._types import validate_polars_join
from pytred.exceptions import DuplicatedError
from pytred.exceptions import InvalidReturnValueError
from pytred.exceptions import SchemaValidationError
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
    wrapper: Callable[P, Frame],
    order: int | None,
    join: PolarsJoinMethod | None,
    keys: tuple[str, ...],
    is_optional: bool,
    annotations: dict[str, object],
    metadata: TableMetadata | None = None,
) -> None:
    """Attach the table declaration to ``wrapper`` for DataHub to inspect.

    An ``order`` of ``None`` requests automatic ordering. The ``join`` strategy
    and ``keys`` describe how to join the result to the root. ``is_optional``
    allows the step to be skipped when a dependency is unavailable.
    ``annotations`` holds the resolved Pandera types for inspection, and
    ``metadata`` describes the output table.
    """
    vars(wrapper)["__pytred_meta__"] = {
        "meta_type": "table",
        "table_process_order": order,
        "join": join,
        "keys": None if (len(keys) == 0 or keys[0] is None) else keys,
        "is_optional": is_optional,
        "annotations": annotations,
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


def validate_table_keys(df: pl.DataFrame, keys: Sequence[str], name: str) -> None:
    """Check the return type and required columns of a table result.

    Return ``None`` on success, leaving the frame unchanged.

    Parameters
    ----------
    df : pl.DataFrame
        Value returned by the decorated function.
    keys : Sequence[str]
        Required column names. Pass an empty sequence to check only the
        return type. Repeated key values are allowed.
    name : str
        Function name to report for an invalid return type.

    Raises
    ------
    InvalidReturnValueError
        The function returned something other than a Polars DataFrame.
    ValueError
        At least one required column is absent.
    """
    if not isinstance(df, pl.DataFrame):
        raise InvalidReturnValueError(f"{name} must return a Polars DataFrame, got {type(df)}.")
    if keys and not set(keys).issubset(df.columns):
        raise ValueError(
            f"Expected keys not found in DataFrame columns: expected {keys}, found {df.columns}."
        )


def validate_unique(
    key: str, *other_keys: str
) -> Callable[[Callable[P, Frame]], Callable[P, Frame]]:
    """Require unique key combinations in the returned DataFrame.

    Place ``@validate_unique("id")`` above the table decorator to check the
    result after any Pandera return conversion, or below it to check the
    method's original output. Each decorator checks its keys once, including
    on direct calls. Use ``@validate_unique("id", "day")`` for a composite key.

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
        A column name is not a string.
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
        """Check the output of ``func`` and record the keys for table inspection."""

        @wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> Frame:
            """Forward ``args`` and ``kwargs`` and return the frame if its keys are unique."""
            frame = func(*args, **kwargs)
            validate_table_keys(frame, keys, func.__name__)
            if frame.n_unique(subset=keys) != frame.height:
                raise DuplicatedError(
                    f"There are duplicate values based on the specified keys {keys} "
                    f"returned by {func.__name__}."
                )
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
    All annotations must resolve when the decorator runs. Define models
    at module scope before the decorated function or its enclosing class.
    Pandera's ``check_types`` validates each ``DataFrame[Model]`` argument and
    return value independently on direct calls and pipeline runs. Use
    ``pl.DataFrame`` or omit the annotation to skip a particular check.

    Parameters
    ----------
    order : int, optional
        Non-negative execution order. Omit on any step to resolve dependencies
        for the whole hub, respecting the relative order of numbered steps.
        Use `@polars_table()` or `@polars_table("id", join="left")` to omit it.
    keys : str
        Join column names returned by the method. Omit keys for `join=None`
        and `join="cross"`. Other joins require at least one key. Repeated
        keys are allowed. Place `@validate_unique("id")` above this decorator
        to check the converted result or below it to check the original output.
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
    TypeError
        The keyword `order` was supplied together with positional keys, a
        type reference could not be resolved, or a Pandera model was invalid.
    ValueError
        The order is not a non-negative integer, the join strategy is unknown,
        the keys are incompatible with the join strategy, or the returned
        frame lacks a join column after any Pandera conversion.
    InvalidReturnValueError
        The decorated method did not return a Polars DataFrame.
    SchemaValidationError
        Pandera rejected a method argument or the return value.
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

        annotations = method_annotations(func)
        checked = _checked_table(func, annotations)

        @wraps(func)
        def _wrapper(*args: P.args, **kwargs: P.kwargs) -> Frame:
            """Return the result for ``args`` and ``kwargs`` after conversion and key checks."""
            df = checked(*args, **kwargs)
            validate_table_keys(df, keys, func.__name__)
            return df

        _set_table_metadata_to_function(
            _wrapper,
            order=order,
            join=join,
            keys=keys,
            is_optional=is_optional,
            annotations=annotations,
            metadata=metadata,
        )

        return _wrapper

    return decorator


polars_optional_table = partial(polars_table, is_optional=True)


def _checked_table(func: Callable[P, Frame], annotations: dict[str, object]) -> Callable[P, Frame]:
    """Return ``func`` with Pandera checks for its resolved frame ``annotations``."""
    if not annotations:
        return func

    @wraps(func)
    def produce(*args: P.args, **kwargs: P.kwargs) -> Frame:
        """Call ``func`` with checked ``args`` and ``kwargs`` and require a Polars result."""
        try:
            frame = func(*args, **kwargs)
        except (SchemaError, SchemaErrors) as error:
            raise SchemaValidationError(
                f"Pandera validation failed inside {func.__qualname__}: {error}"
            ) from error
        validate_table_keys(frame, (), func.__name__)
        return frame

    checked: Callable[P, Frame] = produce
    for name, hint in reversed(annotations.items()):
        checked = _check_annotation(checked, name, hint)

    signature = inspect.signature(func)
    if all(p.default is p.empty for p in signature.parameters.values() if p.name in annotations):
        return checked

    @wraps(func)
    def with_defaults(*args: P.args, **kwargs: P.kwargs) -> Frame:
        """Supply values omitted from ``args`` and ``kwargs`` and return the checked result."""
        bound = signature.bind(*args, **kwargs)
        bound.apply_defaults()
        return checked(*bound.args, **bound.kwargs)

    return with_defaults


def _check_annotation(
    method: Callable[P, Frame], name: str, annotation: object
) -> Callable[P, Frame]:
    """Return a Pandera wrapper for the resolved ``annotation`` on ``method``.

    Give check_types one parameter or the return value at a time because
    Pandera's SchemaError does not name the argument that failed.
    """
    model = frame_schema(annotation)
    assert model is not None
    location = "return value" if name == "return" else f"argument {name!r}"
    table = method.__qualname__.split("<locals>.")[-1]

    # Give Pandera a resolved annotation without changing the method's signature.
    target = partial(method)
    target.__annotations__ = {name: annotation}
    checked = pa.check_types(target)

    @wraps(method)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> Frame:
        """Return the checked frame for ``args`` and ``kwargs`` or identify the failed check."""
        try:
            return checked(*args, **kwargs)
        except (SchemaError, SchemaErrors) as error:
            raise SchemaValidationError(
                f"{table} {location} failed {model.__name__} validation: {error}"
            ) from error

    return wrapper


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
