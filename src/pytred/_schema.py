"""Polars schema annotations and validation for one pipeline run."""

from typing import get_args
from typing import get_origin

from pandera.polars import DataFrameModel
from pandera.typing.polars import DataFrame
import polars as pl

from pytred.exceptions import SchemaValidationError


Schema = type[DataFrameModel]


def frame_schema(annotation: object) -> Schema | None:
    if get_origin(annotation) is not DataFrame:
        return None
    (model,) = get_args(annotation)
    if not isinstance(model, type) or not issubclass(model, DataFrameModel):
        raise TypeError(f"Expected a pandera.polars.DataFrameModel, got {model!r}.")
    return model


class SchemaValidator:
    """Reuse each validated frame, including coercions, during one execute() call."""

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
