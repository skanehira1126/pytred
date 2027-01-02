"""Resolve Polars schema annotations for DataHub and table decorators."""

from collections.abc import Callable
import inspect
import sys
from typing import get_args
from typing import get_origin
from typing import get_type_hints

from pandera.polars import DataFrameModel
from pandera.typing.polars import DataFrame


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


def method_annotations(method: Callable, owner: type | None = None) -> dict[str, object]:
    """Return the resolved Pandera frame annotations of a decorated ``method``.

    A hub passes the declaring class as ``owner`` so annotations can refer
    to that class and its nested models before the class name is bound.
    Standalone functions omit ``owner`` and resolve models on the first call.
    """
    meta = vars(method)["__pytred_meta__"]
    if "annotations" not in meta:
        namespace = {**vars(owner), owner.__name__: owner} if owner else None
        original = inspect.unwrap(method)
        if sys.version_info >= (3, 14):
            hints = get_type_hints(original, localns=namespace, format=Format.FORWARDREF)
        else:
            hints = get_type_hints(original, localns=namespace)
        meta["annotations"] = {name: hint for name, hint in hints.items() if frame_schema(hint)}
    return meta["annotations"]
