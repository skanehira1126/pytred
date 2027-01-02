"""Resolve Polars schema annotations for DataHub and table decorators."""

from collections.abc import Callable
import inspect
from typing import get_args
from typing import get_origin
from typing import get_type_hints

from pandera.polars import DataFrameModel
from pandera.typing.polars import DataFrame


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


def method_annotations(method: Callable) -> dict[str, object]:
    """Resolve the original ``method`` at decoration time and return its Pandera annotations.

    Keys are parameter names and ``"return"`` for the result. An unresolved
    name in any annotation raises TypeError before filtering for models.
    """
    original = inspect.unwrap(method)
    try:
        hints = get_type_hints(original)
    except (NameError, AttributeError) as error:
        raise TypeError(
            f"Cannot resolve annotations for {original.__qualname__}: {error}. "
            "Define referenced models at module scope before the decorated function."
        ) from error
    return {name: hint for name, hint in hints.items() if frame_schema(hint)}
