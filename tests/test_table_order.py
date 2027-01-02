import sys
from typing import Annotated

import polars as pl
import pytest

from pytred._types import Input
from pytred.data_node import EmptyDataNode
from pytred.decorators import fixed_table
from pytred.decorators import polars_table
from pytred.decorators.polars import polars_optional_table
from pytred.decorators.polars import prepare_input
from pytred.exceptions import TableNotFoundError
from pytred.helpers.decorator import get_metadata
from pytred.helpers.metadata import get_datahub_metadata
from pytred.helpers.visualize import collect_dataflow_elements

from .fixtures.data_hub import RowsHub


def test_self_annotation_before_class_name_is_bound() -> None:
    """Catch an unresolved self annotation even though self is excluded from dependencies."""
    if sys.version_info < (3, 14):
        # Eager evaluation fails before Python calls the decorator.
        expected = pytest.raises(NameError, match="Hub")
    else:
        expected = pytest.raises(TypeError, match=r"Hub\.result.*Hub")

    with expected:

        class Hub(RowsHub):
            """Refer to the enclosing class before the name is bound."""

            @polars_table()
            def result(self: Hub, rows: pl.DataFrame) -> pl.DataFrame:  # noqa: F821
                """Return rows, the only table dependency in this signature."""
                return rows


def test_numbered_steps_keep_ties_gaps_and_parent_offset():
    class Parent(RowsHub):
        @polars_table(7)
        def z(self, rows):
            return rows

        @polars_table(7)
        def a(self, z):
            return z

    class Child(Parent):
        @polars_table(order=0)
        def child(self, a):
            return a

    assert Child.registered_tables_order == {"a": 7, "z": 7, "child": 8}
    # All-numbered hubs retain the runtime error for a late dependency.
    with pytest.raises(TableNotFoundError, match="z"):
        Child().execute(rows=pl.DataFrame())


def test_insert_a_step_without_renumbering_or_adding_data_dependencies():
    class Hub(RowsHub):
        source: Annotated[pl.DataFrame, Input(metadata=None)]

        @fixed_table("source")
        def load(self):
            return pl.DataFrame({"id": [1, 1], "score": [2, 4]})

        @prepare_input("source")
        def prepare(self, source):
            return source.with_columns(score=pl.col("score") + 1)

        @polars_table(0)
        def clean(self, source):
            return source.select("id", "score")

        @polars_table(1, "id", join="left")
        def features(self, rows, stats):
            return rows.join(stats, on="id")

        @polars_table()
        def stats(self, clean):
            return clean.group_by("id").agg(mean=pl.col("score").mean())

    expected = {"clean": 0, "stats": 1, "features": 2}
    assert Hub.registered_tables_order == expected
    assert get_metadata(Hub.features, "table_process_order") == 1
    assert get_metadata(Hub.stats, "table_process_order") is None
    metadata = get_datahub_metadata(Hub)["tables"]
    assert [(t["name"], t["order"]) for t in metadata if t["order"] >= 0] == list(expected.items())
    assert metadata[-1]["depends"] == ["rows", "stats"]

    hub = Hub()
    result = hub.execute(rows=pl.DataFrame({"id": [1]}))
    assert result.to_dict(as_series=False) == {"id": [1], "mean": [4.0]}
    assert hub.table_order == {**expected, "rows": -1, "source": -1}
    elements = [e["data"] for e in collect_dataflow_elements(hub)]
    assert {n["label"]: n["order"] for n in elements if n["kind"] == "process"} == expected
    labels = {n["id"]: n["label"] for n in elements if "label" in n}
    assert [
        labels[e["source"]]
        for e in elements
        if e["kind"] == "dependency" and labels[e["target"]] == "features"
    ] == ["rows", "stats"]
    assert [n["table"] for n in elements if n["kind"] == "join-step"] == ["features"]


def test_automatic_order_runs_ready_steps_before_their_dependents():
    calls = []

    class Parent(RowsHub):
        @classmethod
        @polars_table("id", join="left")
        def a(cls, rows):
            calls.append("a")
            return rows.with_columns(value=1)

        @polars_table()
        def doubled(self, a):
            calls.append("doubled")
            return a.with_columns(value=pl.col("value") * 2)

    class Hub(Parent):
        @polars_table()
        def combined(self, doubled, z):
            calls.append("combined")
            return doubled.join(z, on="id")

        @polars_table("id", join="left")
        def z(self, rows):
            calls.append("z")
            return rows.with_columns(value=2)

    hub = Hub()
    output = hub.execute(rows=pl.DataFrame({"id": [1]}))
    assert calls == ["a", "z", "doubled", "combined"]
    assert output.columns == ["id", "value", "value_z"]
    assert output.rows() == [(1, 1, 2)]


@pytest.mark.parametrize("right, semi, expected", [(0, 1, [1]), (1, 0, [1, 2])])
def test_join_order_changes_rows_even_without_data_dependencies(right, semi, expected):
    pytest.importorskip("polars", minversion="1.1.0")

    class Hub(RowsHub):
        @polars_table(right, "id", join="right")
        def results(self, rows):
            return rows

        @polars_table(semi, "id", join="semi")
        def eligible(self, rows):
            return rows.head(1)

        @polars_optional_table("id", join="left")
        def extra(self, lookup):
            return lookup

    hub = Hub()
    result = hub.execute(rows=pl.DataFrame({"id": [1, 2]}))
    assert sorted(result["id"].to_list()) == expected
    joins = [
        e["data"]["table"]
        for e in collect_dataflow_elements(hub)
        if e["data"]["kind"] == "join-step"
    ]
    assert joins == (["results", "eligible"] if right < semi else ["eligible", "results"])


def test_order_constraint_does_not_propagate_skips():
    class Hub(RowsHub):
        @polars_optional_table(0)
        def extra(self, lookup):
            return lookup

        @polars_optional_table()
        def derived(self, extra):
            return extra

        @polars_table(1, "id", join="left")
        def base(self, rows):
            return rows.with_columns(value=1)

    hub = Hub()
    rows = pl.DataFrame({"id": [1]})
    assert hub.execute(rows=rows).rows() == [(1, 1)]
    assert isinstance(hub.get("derived"), EmptyDataNode)
    hub.execute(rows=rows, lookup=rows.clear())
    assert hub.get("derived", allow_skipped=False).table.is_empty()


def test_child_omission_resolves_parent_ties_without_changing_other_hubs():
    class Parent(RowsHub):
        @polars_table(4)
        def first(self, second):
            return second

        @polars_table(4)
        def second(self, external):
            return external

    class Sibling(Parent):
        pass

    class Child(Parent):
        @polars_table(0)
        def a(self, rows):
            return rows

        @polars_table()
        def external(self, rows):
            return rows

    assert Child.registered_tables_order == {"external": 0, "second": 1, "first": 2, "a": 3}
    assert (
        Parent.registered_tables_order
        == Sibling.registered_tables_order
        == {"first": 4, "second": 4}
    )
    assert get_metadata(Parent.first, "table_process_order") == 4


def test_parent_omission_resolves_child_dependencies_without_loading_inputs():
    class Parent(RowsHub):
        def __init__(self):
            pytest.fail("Class inspection must not construct the hub")

        @fixed_table("rows")
        def load(self):
            pytest.fail("Class inspection must not read inputs")

        @polars_table()
        def parent(self, source):
            return source

        @polars_table(10)
        def start(self, rows):
            return rows

    class Child(Parent):
        @polars_table(0)
        def source(self, rows):
            return rows

    assert Parent.registered_tables_order == {"parent": 0, "start": 1}
    assert Child.registered_tables_order == {"start": 0, "source": 1, "parent": 2}
    assert get_metadata(Parent.parent, "table_process_order") is None


def test_self_reference_fails_at_class_definition():
    with pytest.raises(ValueError, match="step -> step"):

        class Hub(RowsHub):
            @polars_table()
            def step(self, step):
                return step


def test_cycle_reports_the_path_at_class_definition():
    with pytest.raises(ValueError, match=r"first -> second -> first|second -> first -> second"):

        class Hub(RowsHub):
            @polars_table()
            def first(self, second):
                return second

            @polars_table()
            def second(self, first):
                return first


def test_order_cannot_force_a_consumer_before_its_producer():
    with pytest.raises(ValueError, match=r"first -> second -> first|second -> first -> second"):

        class Hub(RowsHub):
            @polars_table(0)
            def first(self, second):
                return second

            @polars_table(1)
            def second(self, rows):
                return rows

            @polars_table()
            def extra(self, rows):
                return rows
