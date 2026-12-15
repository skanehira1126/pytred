from __future__ import annotations

from pathlib import Path
from typing import Annotated

import polars as pl
from polars.testing import assert_frame_equal
import pytest

from pytred import DataHub
from pytred import DataNode
from pytred._types import Input
from pytred._types import Root
from pytred.decorators import cached_fixed_table
from pytred.decorators import fixed_table
from pytred.decorators import polars_table
from pytred.decorators.polars import prepare_input
from pytred.decorators.polars import validate_raw_inputs
from pytred.exceptions import InvalidReturnValueError
from pytred.helpers.metadata import get_datahub_metadata
from pytred.helpers.visualize import collect_dataflow_elements
from pytred.metadata import TableMetadata


def test_cached_master_is_per_hub_and_fixed_input_refreshes_each_run():
    masters = iter([["A", "B"], ["B"]])
    prices = iter([10, 20, 30])

    class ByCode(DataHub):
        rows: Annotated[pl.DataFrame, Input(metadata=None)]

        @cached_fixed_table
        def master(self) -> Annotated[pl.DataFrame, Root(metadata=None)]:
            return pl.DataFrame({"code": next(masters)})

        @fixed_table
        def rates(self) -> Annotated[pl.DataFrame, Input(metadata=None)]:
            return pl.DataFrame({"price": [next(prices)]})

        @polars_table(0, "code", join="left")
        def totals(self, rows, rates):
            return rows.select("code", total=pl.col("qty") * rates.item())

    hub = ByCode()
    assert hub.get_root_table_name() == "master"
    assert set(hub.get_input_table_names()) == {"master", "rows", "rates"}
    first = hub.execute(rows=pl.DataFrame({"code": ["A"], "qty": [2]}))
    assert first.sort("code").rows() == [("A", 20), ("B", None)]
    batch = pl.DataFrame({"code": ["B"], "qty": [3]})
    assert hub(rows=batch).sort("code").rows() == [("A", None), ("B", 60)]
    assert ByCode().execute(rows=batch).rows() == [("B", 90)]


def test_hooks_receive_raw_fixed_tables_each_run():
    batches = iter([[1], [2]])
    validated = []

    class Hub(DataHub):
        @fixed_table
        def rows(self) -> Annotated[pl.DataFrame, Root(metadata=None)]:
            return pl.DataFrame({"id": next(batches)})

        @cached_fixed_table
        def catalog(self) -> Annotated[pl.DataFrame, Input(metadata=None)]:
            return pl.DataFrame({"id": [1, 2], "price": [10, 20]})

        @validate_raw_inputs
        def check_catalog(self, catalog):
            validated.append(catalog.height)

        @prepare_input("catalog")
        def select_rows(self, catalog, rows):
            return catalog.join(rows, on="id", how="semi")

        @polars_table(0, "id", join="left")
        def prices(self, catalog):
            return catalog

    hub = Hub()
    assert hub.execute().rows() == [(1, 10)]
    assert hub.execute().rows() == [(2, 20)]
    assert validated == [2, 2]
    assert_frame_equal(hub.get("catalog").table, hub.catalog.tail(1))


def test_inspection_finds_inherited_fixed_root_without_loading_it():
    class Parent(DataHub):
        details = TableMetadata(description="Codes")

        @cached_fixed_table
        def master(self) -> Annotated[pl.DataFrame, Root(metadata=details)]:
            pytest.fail("Inspection must not load the master")

    class Child(Parent):
        details = TableMetadata(description="Other")

    (entry,) = get_datahub_metadata(Child)["tables"]
    assert entry["name"] == "master"
    assert entry["order"] == -1
    assert entry["metadata"]["description"] == "Codes"
    lines = Path(__file__).read_text().splitlines()
    assert lines[entry["source"]["line"] - 1].strip() == "@cached_fixed_table"
    elements = collect_dataflow_elements(Child())
    root = next(e["data"] for e in elements if e["data"]["kind"] == "root")
    assert root["label"] == "master"
    assert root["description"] == "Codes"


def test_invalid_arguments_fail_before_loading_fixed_tables():
    class Hub(DataHub):
        rows: Annotated[pl.DataFrame, Input(metadata=None)]

        @fixed_table
        def master(self) -> Annotated[pl.DataFrame, Root(metadata=None)]:
            pytest.fail("Invalid arguments must not trigger a load")

        @cached_fixed_table
        def lookup(self) -> Annotated[pl.DataFrame, Input(metadata=None)]:
            pytest.fail("Invalid arguments must not trigger a load")

    hub = Hub()
    with pytest.raises(ValueError, match="Missing required input tables: rows"):
        hub.execute()
    with pytest.raises(ValueError, match="master"):
        hub.execute(rows=pl.DataFrame(), master=pl.DataFrame())
    node = DataNode(pl.DataFrame(), keys=None, join=None, name="lookup")
    with pytest.raises(ValueError, match="lookup"):
        hub.execute(node, rows=pl.DataFrame())


def test_invalid_result_is_not_cached():
    frames = iter([None, pl.DataFrame(schema={"id": pl.Int64})])

    class Hub(DataHub):
        @cached_fixed_table
        def master(self) -> Annotated[pl.DataFrame, Root(metadata=None)]:
            return next(frames)

    hub = Hub()
    with pytest.raises(InvalidReturnValueError, match="Hub.master"):
        hub.execute()
    assert_frame_equal(hub.execute(), pl.DataFrame(schema={"id": pl.Int64}))


def test_fixed_getter_requires_a_marked_return():
    with pytest.raises(TypeError, match="master.*Annotated"):

        class Unmarked(DataHub):
            @fixed_table
            def master(self) -> pl.DataFrame:
                return pl.DataFrame()


def test_fixed_getter_cannot_depend_on_another_table():
    with pytest.raises(TypeError, match="master.*self"):

        class WithDependency(DataHub):
            @cached_fixed_table
            def master(self, rows) -> Annotated[pl.DataFrame, Root(metadata=None)]:
                return rows


def test_fixed_getter_cannot_replace_the_prepared_root_property():
    with pytest.raises(ValueError, match="root_df"):

        class Hub(DataHub):
            @fixed_table
            def root_df(self) -> Annotated[pl.DataFrame, Root(metadata=None)]:
                return pl.DataFrame()


def test_fixed_tables_cannot_duplicate_fields_roots_or_inherited_methods():
    class Parent(DataHub):
        @fixed_table
        def master(self) -> Annotated[pl.DataFrame, Root(metadata=None)]:
            return pl.DataFrame()

    with pytest.raises(ValueError, match="Root"):

        class TwoRoots(Parent):
            rows: Annotated[pl.DataFrame, Root(metadata=None)]

    with pytest.raises(ValueError, match="master"):

        class DuplicateField(Parent):
            master: Annotated[pl.DataFrame, Input(metadata=None)]

    with pytest.raises(ValueError, match="inherited pipeline method 'master'"):

        class Shadowed(Parent):
            def master(self):
                return pl.DataFrame()
