"""Polars schema annotations and validation for pipelines and direct table calls."""

from collections.abc import Callable
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
import inspect
import sys
from typing import get_args
from typing import get_origin
from typing import get_type_hints

from pandera.polars import DataFrameModel
from pandera.typing.polars import DataFrame
import polars as pl

from pytred.exceptions import SchemaValidationError


if sys.version_info >= (3, 14):
    from annotationlib import Format


Schema = type[DataFrameModel]


def frame_schema(annotation: object) -> Schema | None:
    """Return the Polars model from a Pandera ``DataFrame[Model]`` annotation.

    Return ``None`` for other annotations, including ``pl.DataFrame``, to
    skip validation. Raise TypeError if the Pandera frame's type argument
    is not a Polars ``DataFrameModel`` subclass.
    """
    if get_origin(annotation) is not DataFrame:
        return None
    (model,) = get_args(annotation)
    if not isinstance(model, type) or not issubclass(model, DataFrameModel):
        raise TypeError(f"Expected a pandera.polars.DataFrameModel, got {model!r}.")
    return model


def method_signature(method: Callable) -> inspect.Signature:
    """Return the signature of ``method`` even if its class name is still a forward reference."""
    if sys.version_info >= (3, 14):
        return inspect.signature(method, annotation_format=Format.FORWARDREF)
    return inspect.signature(method)


def method_schemas(method: Callable, owner: type | None = None) -> dict[str, Schema]:
    """Return the Pandera models cached on a decorated table method.

    The mapping uses parameter names for arguments and ``"return"`` for
    the result, omitting annotations without a model. The first lookup
    resolves the original function's annotations and stores the mapping
    on ``method`` for both inspection and validation.

    A hub passes the declaring class as ``owner`` so annotations can refer
    to that class and its nested models before the class name is bound.
    Standalone functions omit ``owner`` and resolve models on the first call.
    """
    meta = vars(method)["__pytred_meta__"]
    if "schemas" not in meta:
        namespace = {**vars(owner), owner.__name__: owner} if owner else None
        original = inspect.unwrap(method)
        if sys.version_info >= (3, 14):
            hints = get_type_hints(original, localns=namespace, format=Format.FORWARDREF)
        else:
            hints = get_type_hints(original, localns=namespace)
        meta["schemas"] = {
            name: model for name, hint in hints.items() if (model := frame_schema(hint))
        }
    return meta["schemas"]


class SchemaValidator:
    """Reuse Pandera results within one pipeline run or direct table call.

    The cache distinguishes frames by identity and models by class.
    Treat cached frames as read-only because in-place edits leave their
    identity unchanged.
    """

    def __init__(self) -> None:
        """Start with an empty cache of original and validated frames."""
        self._frames: dict[tuple[int, Schema], tuple[pl.DataFrame, pl.DataFrame]] = {}

    def validate(self, frame: pl.DataFrame, schema: Schema, location: str) -> pl.DataFrame:
        """Validate a frame once per model and retain any Pandera conversions.

        Parameters
        ----------
        frame : pl.DataFrame
            Prepared input, method argument or return value to check.
        schema : Schema
            Pandera model declared for this use of the frame.
        location : str
            Input, argument or return value to identify in a validation error.

        Returns
        -------
        pl.DataFrame
            The frame returned by Pandera. Passing either the original frame
            or this result with the same model reuses the validated result.

        Raises
        ------
        SchemaValidationError
            The model rejected the frame. The original exception is available
            as ``__cause__``.
        """
        key = (id(frame), schema)
        if key in self._frames:
            return self._frames[key][1]

        try:
            result = schema.validate(frame)
        except Exception as error:
            raise SchemaValidationError(
                f"{location} failed {schema.__name__} validation: {error}"
            ) from error

        # Pandera can return a new frame. Keep both alive so neither id can
        # be reused, and accept either one at the next boundary.
        self._frames[key] = self._frames[id(result), schema] = (frame, result)
        return result


_current_validator: ContextVar[SchemaValidator | None] = ContextVar("validator", default=None)


@contextmanager
def validation_run() -> Iterator[SchemaValidator]:
    """Scope validation to one pipeline run, restoring the previous context on exit.

    Yields
    ------
    SchemaValidator
        A fresh validator shared by prepared inputs and table calls in this run.
    """
    validator = SchemaValidator()
    token = _current_validator.set(validator)
    try:
        yield validator
    finally:
        _current_validator.reset(token)


def table_validator() -> SchemaValidator:
    """Return the active run's validator or a fresh one for a call outside a run."""
    return _current_validator.get() or SchemaValidator()
