from __future__ import annotations

from typing import Annotated

from pandera.errors import SchemaError
import pandera.polars as pa
from pandera.typing.polars import DataFrame
import polars as pl
import pytest

from pytred import DataHub
from pytred import DataNode
from pytred._types import Input
from pytred._types import Root
from pytred.data_node import EmptyDataNode
from pytred.decorators import fixed_table
from pytred.decorators import polars_table
from pytred.decorators import validate_unique
from pytred.decorators.polars import polars_optional_table
from pytred.decorators.polars import prepare_input
from pytred.exceptions import DuplicatedError
from pytred.exceptions import SchemaValidationError
from pytred.helpers.metadata import get_datahub_metadata
from pytred.metadata import ColumnMetadata
from pytred.metadata import TableMetadata

from .fixtures.data_hub import RowsHub


class Entry(pa.DataFrameModel):
    race_id: int
    boat_no: int
    racer_id: int


class Racer(pa.DataFrameModel):
    racer_id: int
    score: float = pa.Field(ge=0)


class Stats(pa.DataFrameModel):
    racer_id: int
    mean_score: float


class Feature(pa.DataFrameModel):
    race_id: int
    boat_no: int
    mean_score: float


class Ids(pa.DataFrameModel):
    id: int = pa.Field(coerce=True)


@pytest.mark.parametrize(
    "producer, consumer", [((0,), (1,)), ((), (1,)), ((), ())], ids=["manual", "mixed", "auto"]
)
def test_race_features_and_metadata_across_order_modes(producer, consumer):
    details = TableMetadata(columns=(ColumnMetadata(name="mean_score", unit="points"),))

    class RaceHub(DataHub):
        entries: Annotated[DataFrame[Entry], Root(metadata=None)]
        racers: Annotated[DataFrame[Racer], Input(metadata=None)]

        @polars_table(*consumer, "race_id", "boat_no", join="left")
        def features(
            self, entries: DataFrame[Entry], racer_stats: DataFrame[Stats]
        ) -> DataFrame[Feature]:
            return entries.join(racer_stats, on="racer_id").select(
                "race_id", "boat_no", "mean_score"
            )

        @polars_table(*producer, metadata=details)
        def racer_stats(self, racers: DataFrame[Racer]) -> DataFrame[Stats]:
            return racers.group_by("racer_id").agg(mean_score=pl.col("score").mean())

    assert RaceHub.get_schema("entries") is Entry
    assert RaceHub.get_schema("racer_stats") is Stats
    assert RaceHub.get_schema("features", argument="racer_stats") is Stats
    assert RaceHub.get_schema("features") is Feature
    hub = RaceHub()
    entries = pl.DataFrame({"race_id": [7], "boat_no": [1], "racer_id": [9]})
    racers = pl.DataFrame({"racer_id": [9, 9], "score": [2.0, 4.0]})
    result = hub.execute(entries=entries, racers=racers)
    assert result.columns == [*entries.columns, "mean_score"]
    assert result.rows() == [(7, 1, 9, 3.0)]
    assert hub.get("racer_stats").metadata is details
    assert hub.get("racer_stats").table.rows() == [(9, 3.0)]

    with pytest.raises(SchemaValidationError, match="RaceHub input 'racers'.*Racer"):
        hub.execute(entries=entries, racers=racers.with_columns(score=-1.0))


def test_inherited_schema_inspection_needs_no_data_or_instance():
    class Parent(DataHub):
        rows: Annotated[DataFrame[Entry], Root(metadata=TableMetadata(description="Entries"))]

        @fixed_table("rows")
        def load(self):
            pytest.fail("must not load fixed tables")

        @polars_table()
        def output(self: Parent, rows: DataFrame[Entry]) -> DataFrame[Entry]:
            return rows

    class Child(Parent):
        def __init__(self):
            pytest.fail("must not instantiate the hub")

    assert Child.get_schema("rows") is Entry
    assert Child.get_schema("output", argument="rows") is Entry
    assert Child.get_schema("output") is Entry
    assert get_datahub_metadata(Child)["tables"][0]["metadata"]["description"] == "Entries"


def test_each_hub_keeps_its_resolved_order_and_consumer_schemas_across_runs():
    loads = []
    details = TableMetadata(description="Joined features")

    class Parent(DataHub):
        rows: Annotated[pl.DataFrame, Root(metadata=None)]

        class Labels(pa.DataFrameModel):
            id: str

        @fixed_table("rows")
        def load(self):
            loads.append(1)
            return pl.DataFrame({"id": ["01"]})

        @polars_table(0)
        def clean(self, rows):
            return rows

        @polars_table(1, "id", join="left", is_optional=True, metadata=details)
        def features(self, clean: DataFrame[Labels], numbers):
            return clean.with_columns(number=numbers["id"])

    class Child(Parent):
        @polars_table()
        def numbers(self, clean: DataFrame[Ids]) -> DataFrame[Ids]:
            return clean

    class Sibling(Parent):
        pass

    feature = Child._table_info["features"]
    assert (feature.declared_order, feature.order) == (1, 2)
    assert feature.depends == ("clean", "numbers")
    assert feature.argument_schemas == {"clean": Parent.Labels}
    assert Child.get_schema("numbers", argument="clean") is Ids
    assert Child._table_info["rows"].fixed_getter == "load"
    assert Child.table_join_info["features"] == "left"
    assert Child.table_join_keys["features"] == ("id",)
    assert not loads

    hub = Child()
    for _ in range(2):
        assert hub.execute().rows() == [("01", 1)]
        assert hub.get("features").metadata is details
        assert hub.get("clean").table.item() == "01"
    assert loads == [1, 1]
    for cls in (Parent, Sibling):
        assert cls.registered_tables_order == {"clean": 0, "features": 1}
        assert cls._table_info["features"].order == 1
        assert cls().execute().rows() == [("01",)]


def test_reject_non_model_parameter_on_pandera_dataframe():
    with pytest.raises(TypeError, match="DataFrameModel"):

        class Invalid(DataHub):
            rows: Annotated[DataFrame[str], Root(metadata=None)]


@pytest.mark.parametrize("data", [{"racer_id": [1]}, {"racer_id": [1], "score": ["bad"]}])
def test_invalid_argument_stops_before_the_method_and_preserves_the_cause(data):
    class Hub(RowsHub):
        @polars_table()
        def stats(self, source: DataFrame[Racer]) -> pl.DataFrame:
            pytest.fail("method must not receive invalid data")

    assert Hub.get_schema("stats") is None
    with pytest.raises(SchemaValidationError, match="Hub.stats argument 'source'.*Racer") as error:
        Hub().execute(rows=pl.DataFrame(), source=pl.DataFrame(data))
    assert isinstance(error.value.__cause__, SchemaError)
    assert "score" in str(error.value.__cause__)


def test_invalid_return_is_not_registered_or_sent_to_consumers():
    class Hub(RowsHub):
        @polars_table()
        def racer_stats(self, rows) -> DataFrame[Stats]:
            return rows

        @polars_table()
        def features(self, racer_stats):
            pytest.fail("consumer must not run")

    hub = Hub()
    rows = pl.DataFrame({"racer_id": [1]})
    with pytest.raises(SchemaValidationError, match="racer_stats return value.*Stats.*mean_score"):
        hub.racer_stats(rows)
    with pytest.raises(SchemaValidationError, match="racer_stats return value.*Stats.*mean_score"):
        hub.execute(rows=rows)
    with pytest.raises(KeyError):
        hub.get("racer_stats")


def test_plain_frames_skip_pandera_but_keep_key_checks() -> None:
    """Use plain Polars annotations for unchecked data with explicit key constraints."""

    class Hub(RowsHub):
        @validate_unique("id")
        @polars_table("id", join="left")
        def result(self, rows: pl.DataFrame) -> pl.DataFrame:
            """Keep string IDs unchanged."""
            return rows

    hub = Hub()
    rows = pl.DataFrame({"id": ["1", "01"]})
    assert hub.get_schema("rows") is None
    assert hub.get_schema("result", argument="rows") is None
    assert hub.get_schema("result") is None
    assert hub.result(rows) is rows
    assert hub.execute(rows=rows).rows() == [("1",), ("01",)]
    with pytest.raises(DuplicatedError):
        hub.execute(rows=pl.DataFrame({"id": [1, 1]}))
    with pytest.raises(ValueError, match="keys"):
        hub.execute(rows=pl.DataFrame({"other": [1]}))


def test_only_annotated_arguments_are_converted_on_direct_and_pipeline_calls() -> None:
    """The same frame can be used as a Polars argument and a coerced Pandera argument."""

    class Hub(RowsHub):
        @polars_table()
        def result(self, rows: pl.DataFrame, lookup: DataFrame[Ids]) -> pl.DataFrame:
            """Return the original and converted identifiers side by side."""
            return rows.with_columns(number=lookup["id"])

    hub = Hub()
    rows = pl.DataFrame({"id": ["01"]})
    assert hub.result(lookup=rows, rows=rows).rows() == [("01", 1)]
    hub.execute(rows=rows, lookup=rows)
    assert hub.get("result").table.rows() == [("01", 1)]
    assert hub.get("lookup").table.item() == "01"
    with pytest.raises(SchemaValidationError, match="result argument 'lookup'.*Ids"):
        hub.result(rows, pl.DataFrame({"id": ["bad"]}))


def test_prepared_fixed_root_is_validated_and_coerced_on_each_run():
    values = iter(["1", "bad", "3"])

    class Hub(DataHub):
        rows: Annotated[DataFrame[Ids], Root(metadata=None)]

        @fixed_table("rows", cache=True)
        def load(self):
            return pl.DataFrame({"raw": ["original"]})

        @prepare_input("rows")
        def prepare(self, rows):
            assert rows.columns == ["raw"]
            return rows.select(id=pl.lit(next(values)))

    hub = Hub()
    assert hub.execute().rows() == [(1,)]
    assert hub.root_df.schema["id"] == pl.Int64
    with pytest.raises(SchemaValidationError, match="input 'rows'"):
        hub.execute()
    assert hub.execute().rows() == [(3,)]
    assert hub.load().columns == ["raw"]


def test_identity_cache_is_per_frame_schema_and_run(monkeypatch):
    calls = []
    validate = Ids.validate

    def count(frame):
        calls.append(frame.item())
        return validate(frame)

    monkeypatch.setattr(Ids, "validate", count)

    class Hub(DataHub):
        rows: Annotated[DataFrame[Ids], Root(metadata=None)]
        lookup: Annotated[DataFrame[Ids], Input(metadata=None)]

        @polars_table()
        def first(self, rows: DataFrame[Ids]) -> DataFrame[Ids]:
            return rows

        @polars_table()
        def second(self, first: DataFrame[Ids], lookup: DataFrame[Ids]):
            return first.vstack(lookup)

    data = pl.DataFrame({"id": ["2"]})
    node = DataNode(data, None, None, "lookup", metadata=TableMetadata(description="Raw"))
    hub = Hub()
    for _ in range(2):
        hub.execute(node, rows=data)
        assert hub.get("second").table.rows() == [(2,), (2,)]
        assert hub.get("lookup").metadata is node.metadata
    assert calls == ["2", "2"]
    assert node.table.item() == "2"
    assert hub.first(data).item() == 2
    assert hub.first(data).item() == 2
    assert calls == ["2"] * 4


def test_direct_calls_return_the_filtered_frame_without_registering_it() -> None:
    """The model can remove columns before returning to a direct caller or a consumer."""

    class Hub(RowsHub):
        class OnlyIds(pa.DataFrameModel):
            id: int

            class Config:
                strict = "filter"

        @polars_table()
        def result(self, rows: pl.DataFrame) -> DataFrame[OnlyIds]:
            """Let the return schema select the output columns."""
            return rows

    hub = Hub()
    rows = pl.DataFrame({"id": [1], "extra": [2]})
    assert hub.result(rows).columns == ["id"]
    with pytest.raises(KeyError):
        hub.get("result")
    hub.execute(rows=rows)
    assert hub.get("result").table.columns == ["id"]
    assert hub.root_df.columns == ["id", "extra"]


def test_argument_coercion_is_local_and_does_not_replace_producer_result():
    class Hub(RowsHub):
        class TextIds(pa.DataFrameModel):
            id: str

        @polars_table()
        def source(self, rows) -> DataFrame[TextIds]:
            return rows

        @polars_table("id", join="left")
        def result(self, source: DataFrame[Ids]):
            return source.select(id=pl.col("id").cast(pl.String), numeric=pl.col("id"))

    hub = Hub()
    assert hub.execute(rows=pl.DataFrame({"id": ["2"]})).rows() == [("2", 2)]
    assert hub.get("source").table.item() == "2"


def test_join_uses_coerced_output_and_rejects_duplicate_keys_after_conversion() -> None:
    """Coercing two distinct strings to the same integer violates a unique key."""

    class Hub(RowsHub):
        @validate_unique("id")
        @polars_table("id", join="left")
        def joined(self, source: pl.DataFrame) -> DataFrame[Ids]:
            """Return source for conversion to integer IDs."""
            return source

    hub = Hub()
    rows = pl.DataFrame({"id": [1]})
    result = hub.execute(rows=rows, source=pl.DataFrame({"id": ["1"], "score": [5]}))
    assert result.rows() == [(1, 5)]
    assert hub.get("joined").table["id"].item() == 1
    with pytest.raises(DuplicatedError):
        hub.execute(rows=rows, source=pl.DataFrame({"id": ["1", "01"]}))
    with pytest.raises(KeyError):
        hub.get("joined")


def test_coerced_keys_can_repeat_without_validate_unique() -> None:
    """A one-to-many join preserves rows whose keys collide after schema conversion."""

    class Hub(RowsHub):
        @polars_table("id", join="left")
        def joined(self, source: pl.DataFrame) -> DataFrame[Ids]:
            """Return source for conversion to integer IDs."""
            return source

    result = Hub().execute(
        rows=pl.DataFrame({"id": [1]}), source=pl.DataFrame({"id": ["1", "01"]})
    )
    assert result.rows() == [(1,), (1,)]


def test_validate_unique_after_coercion_without_a_join(monkeypatch: pytest.MonkeyPatch) -> None:
    """Count one scan per constraint on the converted output, in either decorator order."""
    checks = []
    n_unique = pl.DataFrame.n_unique

    def count(frame: pl.DataFrame, subset: tuple[str, ...]) -> int:
        """Record the ID type and key subset for each uniqueness scan of the frame."""
        checks.append((frame.schema["id"], subset))
        return n_unique(frame, subset=subset)

    monkeypatch.setattr(pl.DataFrame, "n_unique", count)

    class Hub(RowsHub):
        """Convert the ID while keeping a second unique column."""

        @classmethod
        @validate_unique("code")
        @polars_table()
        @validate_unique("id")
        def codes(cls, rows: pl.DataFrame) -> DataFrame[Ids]:
            """Return rows for conversion to integer IDs."""
            return rows

    hub = Hub()
    rows = pl.DataFrame({"id": ["1", "2"], "code": ["A", "B"]})
    assert hub.codes(rows).rows() == [(1, "A"), (2, "B")]
    assert checks == [(pl.Int64, ("id",)), (pl.Int64, ("code",))]

    checks.clear()
    hub.execute(rows=rows)
    assert checks == [(pl.Int64, ("id",)), (pl.Int64, ("code",))]

    checks.clear()
    with pytest.raises(DuplicatedError, match="codes"):
        hub.execute(rows=pl.DataFrame({"id": ["1", "01"], "code": ["A", "B"]}))
    assert checks == [(pl.Int64, ("id",))]


@pytest.mark.parametrize("unique_first", [False, True], ids=["table-above", "unique-above"])
def test_output_checks_follow_conversion_in_either_decorator_order(unique_first: bool) -> None:
    """Both call paths convert IDs, check join columns, then check uniqueness."""
    unique = validate_unique("id")
    table = polars_table("code", join="left")
    outer, inner = (unique, table) if unique_first else (table, unique)

    class Hub(RowsHub):
        """Require integer IDs in the registered result."""

        @outer
        @inner
        def lookup(self, rows: pl.DataFrame) -> DataFrame[Ids]:
            """Return raw rows for ID conversion."""
            return rows

    hub = Hub()
    for call in (hub.execute, hub.lookup):
        with pytest.raises(SchemaValidationError, match="lookup return value"):
            call(rows=pl.DataFrame({"id": ["bad", "bad"]}))
        with pytest.raises(ValueError, match="code"):
            call(rows=pl.DataFrame({"id": ["1", "01"]}))
        with pytest.raises(DuplicatedError, match="lookup"):
            call(rows=pl.DataFrame({"id": ["1", "01"], "code": ["A", "B"]}))


def test_nested_function_still_checks_its_own_output() -> None:
    """Deferring the table check must not suppress an independent helper's validation."""

    @validate_unique("id")
    def checked_rows(rows: pl.DataFrame) -> pl.DataFrame:
        """Return rows with a single record per ID."""
        return rows

    class Hub(RowsHub):
        """Apply a return schema to just the selected row."""

        @polars_table()
        def lookup(self, rows: pl.DataFrame) -> DataFrame[Ids]:
            """Pass rows through the decorated helper before selecting one row."""
            return checked_rows(rows).head(1)

    with pytest.raises(DuplicatedError, match="checked_rows"):
        Hub().execute(rows=pl.DataFrame({"id": [1, 1]}))


def test_skipped_steps_and_order_only_constraints_do_not_validate_arguments():
    class Hub(RowsHub):
        @polars_optional_table(0)
        def optional(self, rows: DataFrame[Entry], missing) -> DataFrame[Stats]:
            pytest.fail("optional step must be skipped")

        @polars_table(1)
        def result(self, rows):
            return rows

        @polars_table()
        def last(self, result):
            return result

    hub = Hub()
    assert hub.execute(rows=pl.DataFrame({"id": [1]})).rows() == [(1,)]
    assert isinstance(hub.get("optional"), EmptyDataNode)
