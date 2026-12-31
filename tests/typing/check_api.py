from typing import Any
from typing import assert_type

import polars as pl

from pytred import DataHub
from pytred import DataNode
from pytred.data_node import EmptyDataNode
from pytred.decorators import polars_table
from pytred.decorators import table
from pytred.decorators.polars import polars_optional_table
from pytred.decorators.polars import prepare_input
from pytred.decorators.polars import validate_raw_inputs


class TypedHub(DataHub):
    @polars_table("id", "day", join="left")
    def automatic(self, rows: pl.DataFrame) -> pl.DataFrame:
        return rows

    @polars_optional_table()
    def omitted(self, rows: pl.DataFrame) -> pl.DataFrame:
        return rows

    @polars_table(0)
    def regular(self, rows: pl.DataFrame) -> pl.DataFrame:
        return rows

    @polars_optional_table(1)
    def optional(self, rows: pl.DataFrame) -> pl.DataFrame:
        return rows

    @table("polars", 2)
    def generic(self, rows: pl.DataFrame) -> pl.DataFrame:
        return rows

    @prepare_input("rows")
    def prepare(self, rows: pl.DataFrame) -> pl.DataFrame:
        return rows

    @validate_raw_inputs
    def validate(self, rows: pl.DataFrame) -> None:
        pass


def check_calls(hub: TypedHub, rows: pl.DataFrame, allow: bool) -> None:
    assert_type(hub.automatic(rows=rows), pl.DataFrame)
    assert_type(hub.omitted(rows=rows), pl.DataFrame)
    hub.automatic(1)  # type: ignore[arg-type]
    hub.omitted(1)  # type: ignore[arg-type]
    assert_type(hub.regular(rows=rows), pl.DataFrame)
    assert_type(hub.optional(rows=rows), pl.DataFrame)
    assert_type(hub.generic(rows=rows), pl.DataFrame)
    assert_type(hub.prepare(rows=rows), pl.DataFrame)
    assert_type(hub.validate(rows=rows), None)
    hub.regular(1)  # type: ignore[arg-type]
    hub.optional(1)  # type: ignore[arg-type]
    hub.generic(1)  # type: ignore[arg-type]
    hub.prepare(1)  # type: ignore[arg-type]
    hub.validate(1)  # type: ignore[arg-type]
    hub.regular(wrong=rows)  # type: ignore[call-arg]
    assert_type(hub.get("regular", allow_skipped=False), DataNode[Any])
    assert_type(hub.get("regular"), DataNode[Any] | EmptyDataNode[Any])
    assert_type(hub.get("regular", allow_skipped=True), DataNode[Any] | EmptyDataNode[Any])
    assert_type(hub.get("regular", allow_skipped=allow), DataNode[Any] | EmptyDataNode[Any])
