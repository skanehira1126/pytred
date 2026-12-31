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
    if get_origin(annotation) is not DataFrame:
        return None
    (model,) = get_args(annotation)
    if not isinstance(model, type) or not issubclass(model, DataFrameModel):
        raise TypeError(f"Expected a pandera.polars.DataFrameModel, got {model!r}.")
    return model


def method_signature(method: Callable) -> inspect.Signature:
    """Read the signature of ``method`` even while its declaring class is being defined."""
    if sys.version_info >= (3, 14):
        return inspect.signature(method, annotation_format=Format.FORWARDREF)
    return inspect.signature(method)


def method_schemas(method: Callable, owner: type | None = None) -> dict[str, Schema]:
    """Resolve Pandera annotations once for both inspection and calls to ``method``.

    A hub supplies the declaring class as ``owner`` before its name is bound in the module.
    Standalone table functions resolve their annotations on the first call.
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
    """Reuse each validated frame, including coercions, during one run or direct call."""

    def __init__(self) -> None:
        self._frames: dict[tuple[int, Schema], tuple[pl.DataFrame, pl.DataFrame]] = {}

    def validate(self, frame: pl.DataFrame, schema: Schema, location: str) -> pl.DataFrame:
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
    """Share one validation cache across the prepared inputs and table calls in a run."""
    validator = SchemaValidator()
    token = _current_validator.set(validator)
    try:
        yield validator
    finally:
        _current_validator.reset(token)


def table_validator() -> SchemaValidator:
    """Use the active run's cache or a fresh cache for a direct call."""
    return _current_validator.get() or SchemaValidator()
