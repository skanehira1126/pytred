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
        master: Annotated[pl.DataFrame, Root(metadata=None)]
        rows: Annotated[pl.DataFrame, Input(metadata=None)]
        rates: Annotated[pl.DataFrame, Input(metadata=None)]

        @fixed_table("master", cache=True)
        def read_codes(self) -> pl.DataFrame:
            return pl.DataFrame({"code": next(masters)})

        @fixed_table("rates")
        def current_prices(self) -> pl.DataFrame:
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

    class Inputs(DataHub):
        rows: Annotated[pl.DataFrame, Root(metadata=None)]
        catalog: Annotated[pl.DataFrame, Input(metadata=None)]

    class Hub(Inputs):
        @fixed_table("rows")
        def next_batch(self) -> pl.DataFrame:
            return pl.DataFrame({"id": next(batches)})

        @fixed_table("catalog", cache=True)
        def load_catalog(self) -> pl.DataFrame:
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
    assert_frame_equal(hub.get("catalog").table, hub.load_catalog().tail(1))


def test_inspection_points_to_the_inherited_field_without_loading_it():
    class Parent(DataHub):
        details = TableMetadata(description="Codes")
        master: Annotated[pl.DataFrame, Root(metadata=details)]

    class Child(Parent):
        details = TableMetadata(description="Other")

        @fixed_table("master", cache=True)
        def get_codes(self) -> pl.DataFrame:
            pytest.fail("Inspection must not load the master")

    (entry,) = get_datahub_metadata(Child)["tables"]
    assert entry["name"] == "master"
    assert entry["order"] == -1
    assert entry["metadata"]["description"] == "Codes"
    lines = Path(__file__).read_text().splitlines()
    assert lines[entry["source"]["line"] - 1].strip().startswith("master: Annotated[")
    elements = collect_dataflow_elements(Child())
    root = next(e["data"] for e in elements if e["data"]["kind"] == "root")
    assert root["label"] == "master"
    assert root["description"] == "Codes"


def test_invalid_arguments_fail_before_loading_fixed_tables():
    class Hub(DataHub):
        master: Annotated[pl.DataFrame, Root(metadata=None)]
        rows: Annotated[pl.DataFrame, Input(metadata=None)]
        lookup: Annotated[pl.DataFrame, Input(metadata=None)]

        @fixed_table("master")
        def read_master(self) -> pl.DataFrame:
            pytest.fail("Invalid arguments must not trigger a load")

        @fixed_table("lookup", cache=True)
        def read_lookup(self) -> pl.DataFrame:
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
        master: Annotated[pl.DataFrame, Root(metadata=None)]

        @fixed_table("master", cache=True)
        def load_master(self) -> pl.DataFrame:
            return next(frames)

    hub = Hub()
    with pytest.raises(InvalidReturnValueError, match="Hub.load_master"):
        hub.execute()
    assert_frame_equal(hub.execute(), pl.DataFrame(schema={"id": pl.Int64}))


@pytest.mark.parametrize("name", ["", None])
def test_fixed_table_requires_a_nonempty_field_name(name):
    with pytest.raises(TypeError, match="name of a declared Root or Input field"):
        fixed_table(name)


def test_fixed_getter_requires_a_declared_target():
    with pytest.raises(TypeError, match="load_master.*typo.*Annotated"):

        class Mismatch(DataHub):
            master: Annotated[pl.DataFrame, Root(metadata=None)]

            @fixed_table("typo")
            def load_master(self) -> pl.DataFrame:
                return pl.DataFrame()


def test_return_annotation_alone_does_not_declare_an_input():
    with pytest.raises(TypeError, match="master.*Annotated"):

        class Unmarked(DataHub):
            @fixed_table("master")
            def read_codes(self) -> Annotated[pl.DataFrame, Root(metadata=None)]:
                return pl.DataFrame()


def test_fixed_getter_cannot_depend_on_another_table():
    with pytest.raises(TypeError, match="master.*self"):

        class WithDependency(DataHub):
            master: Annotated[pl.DataFrame, Root(metadata=None)]

            @fixed_table("master", cache=True)
            def read_master(self, rows) -> pl.DataFrame:
                return rows


def test_fixed_getter_cannot_replace_the_prepared_root_property():
    with pytest.raises(ValueError, match="root_df"):

        class Hub(DataHub):
            master: Annotated[pl.DataFrame, Root(metadata=None)]

            @fixed_table("master")
            def root_df(self) -> pl.DataFrame:
                return pl.DataFrame()


def test_reserved_getter_name_cannot_replace_decorator_collection():
    with pytest.raises(ValueError, match="_get_decorators"):

        class Hub(DataHub):
            master: Annotated[pl.DataFrame, Root(metadata=None)]

            @fixed_table("master")
            def _get_decorators(self) -> pl.DataFrame:
                pytest.fail("Class creation must not invoke the getter")


@pytest.mark.parametrize("cache", [False, True])
def test_duplicate_fixed_target_identifies_both_getters(cache):
    with pytest.raises(ValueError) as error:

        class Hub(DataHub):
            master: Annotated[pl.DataFrame, Root(metadata=None)]

            @fixed_table("master")
            def read_codes(self) -> pl.DataFrame:
                pytest.fail("Duplicate declarations must fail before loading")

            @fixed_table("master", cache=cache)
            def read_backup(self) -> pl.DataFrame:
                pytest.fail("Duplicate declarations must fail before loading")

    assert all(name in str(error.value) for name in ("Hub", "master", "read_codes", "read_backup"))


def test_repeated_method_name_uses_last_definition():
    class Hub(DataHub):
        master: Annotated[pl.DataFrame, Root(metadata=None)]

        @fixed_table("master")
        def load_codes(self) -> pl.DataFrame:
            pytest.fail("The first definition was replaced")

        @fixed_table("master", cache=True)
        def load_codes(self) -> pl.DataFrame:  # noqa: F811
            return pl.DataFrame({"code": ["B"]})

    assert Hub().execute().item() == "B"


def test_direct_method_calls_share_only_successful_results_with_execute():
    attempts = iter([OSError("offline"), 1, 2])

    class Hub(DataHub):
        master: Annotated[pl.DataFrame, Root(metadata=None)]

        @fixed_table("master", cache=True)
        def load_codes(self) -> pl.DataFrame:
            value = next(attempts)
            if isinstance(value, OSError):
                raise value
            return pl.DataFrame({"id": [value]})

    hub = Hub()
    with pytest.raises(OSError, match="offline"):
        hub.load_codes()
    assert hub.load_codes().item() == 1
    assert hub.execute().item() == 1
    assert Hub().execute().item() == 2


def test_two_cached_inputs_keep_independent_raw_frames():
    codes = iter(["A"])
    prices = iter([10])

    class Hub(DataHub):
        master: Annotated[pl.DataFrame, Root(metadata=None)]
        rates: Annotated[pl.DataFrame, Input(metadata=None)]

        @fixed_table("master", cache=True)
        def load_codes(self) -> pl.DataFrame:
            return pl.DataFrame({"code": [next(codes)]})

        @fixed_table("rates", cache=True)
        def load_prices(self) -> pl.DataFrame:
            return pl.DataFrame({"price": [next(prices)]})

    hub = Hub()
    for _ in range(2):
        assert hub.execute().item() == "A"
        assert hub.get("rates").table.item() == 10


def test_inherited_fixed_table_preserves_root_and_method_constraints():
    class Parent(DataHub):
        master: Annotated[pl.DataFrame, Root(metadata=None)]

        @fixed_table("master", cache=True)
        def read_codes(self) -> pl.DataFrame:
            return pl.DataFrame({"id": [1]})

    class Child(Parent):
        pass

    assert Child().execute().rows() == [(1,)]

    with pytest.raises(ValueError, match="Root"):

        class TwoRoots(Parent):
            rows: Annotated[pl.DataFrame, Root(metadata=None)]

    with pytest.raises(ValueError, match="master.*read_codes.*read_other"):

        class Duplicate(Parent):
            @fixed_table("master", cache=True)
            def read_other(self) -> pl.DataFrame:
                return pl.DataFrame()

    with pytest.raises(ValueError, match="inherited pipeline method 'read_codes'"):

        class Shadowed(Parent):
            def read_codes(self):
                return pl.DataFrame()
