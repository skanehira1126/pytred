from __future__ import annotations

from typing import Annotated
from unittest.mock import patch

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
from pytred.decorators import polars as table_decorators
from pytred.decorators import polars_table
from pytred.decorators import validate_unique
from pytred.decorators.polars import polars_optional_table
from pytred.decorators.polars import prepare_input
from pytred.exceptions import DuplicatedError
from pytred.exceptions import InvalidReturnValueError
from pytred.exceptions import SchemaValidationError
from pytred.helpers.metadata import get_datahub_metadata
from pytred.metadata import ColumnMetadata
from pytred.metadata import TableMetadata

from .fixtures.data_hub import RowsHub


class Entry(pa.DataFrameModel):
    """Identify the racer assigned to a boat in a race."""

    race_id: int
    boat_no: int
    racer_id: int


class Racer(pa.DataFrameModel):
    """Require a nonnegative score for each racer observation."""

    racer_id: int
    score: float = pa.Field(ge=0)


class Stats(pa.DataFrameModel):
    """Describe the mean score available for each racer."""

    racer_id: int
    mean_score: float


class Feature(pa.DataFrameModel):
    """Key the racer's mean score by race and boat for the final join."""

    race_id: int
    boat_no: int
    mean_score: float


class Ids(pa.DataFrameModel):
    """Coerce IDs to integers so distinct strings can map to the same key."""

    id: int = pa.Field(coerce=True)


class OnlyIds(pa.DataFrameModel):
    """Keep just the integer ID in the returned frame."""

    id: int

    class Config:
        """Drop undeclared columns during validation."""

        strict = "filter"


class TextIds(pa.DataFrameModel):
    """Require the producer to preserve IDs as strings."""

    id: str


def test_table_checks_are_built_at_decoration_and_run_on_every_call() -> None:
    """Build each validator once, then check new data on direct and pipeline calls."""
    with patch.object(
        table_decorators, "_checked_table", wraps=table_decorators._checked_table
    ) as build:

        @polars_table()
        def convert(rows: DataFrame[Ids]) -> pl.DataFrame:
            """Expose the IDs converted on entry to the standalone function."""
            return rows

        assert build.call_count == 1

        class Hub(RowsHub):
            """Check the return model and a separate join key on the same result."""

            @polars_table("code", join="left")
            def result(self, rows: pl.DataFrame) -> DataFrame[Ids]:
                """Return rows for ID conversion before the join column check."""
                return rows

            assert build.call_count == 2

        assert Hub.get_schema("result") is Ids
        hub = Hub()
        for value in ("01", "02"):
            rows = pl.DataFrame({"code": ["A"], "id": [value]})
            assert convert(rows)["id"].item() == int(value)
            assert hub.result(rows)["id"].item() == int(value)
            hub.execute(rows=rows)
            assert hub.get("result").table["id"].item() == int(value)

        invalid = pl.DataFrame({"code": ["A"], "id": ["bad"]})
        with pytest.raises(SchemaValidationError, match="convert argument 'rows'"):
            convert(invalid)
        with pytest.raises(SchemaValidationError, match="result return value"):
            hub.result(invalid)
        with pytest.raises(ValueError, match="code"):
            hub.execute(rows=pl.DataFrame({"id": ["03"]}))
        assert build.call_count == 2


def test_unresolved_standalone_annotation_fails_during_decoration() -> None:
    """Report an unknown argument type even if the standalone function is never called."""
    with pytest.raises(TypeError, match="unresolved.*MissingModel"):

        @polars_table()
        def unresolved(rows: DataFrame[pa.MissingModel]) -> pl.DataFrame:
            """Return rows with a model that is unavailable at definition time."""
            return rows


def test_unbound_hub_reference_fails_during_decoration() -> None:
    """A postponed annotation cannot refer to a hub whose class body is still executing."""
    with pytest.raises(TypeError, match=r"MyHub\.users.*MyHub"):

        class MyHub(RowsHub):
            """Use a qualified model name before MyHub is bound."""

            class UserSchema(pa.DataFrameModel):
                """Declare the ID column on the pending class."""

                id: int

            @polars_table()
            def users(self, rows: pl.DataFrame) -> DataFrame[MyHub.UserSchema]:
                """Return rows with a return type that needs the unfinished class."""
                return rows

            pytest.fail("the decorator must fail before the class body finishes")


@pytest.mark.parametrize(
    "producer, consumer", [((0,), (1,)), ((), (1,)), ((), ())], ids=["manual", "mixed", "auto"]
)
def test_race_features_and_metadata_across_order_modes(producer, consumer):
    """Preserve schemas, metadata and results across producer and consumer order settings."""
    details = TableMetadata(columns=(ColumnMetadata(name="mean_score", unit="points"),))

    class RaceHub(DataHub):
        """Declare the consumer first to exercise ordering independently of declaration order."""

        entries: Annotated[DataFrame[Entry], Root(metadata=None)]
        racers: Annotated[DataFrame[Racer], Input(metadata=None)]

        @polars_table(*consumer, "race_id", "boat_no", join="left")
        def features(
            self, entries: DataFrame[Entry], racer_stats: DataFrame[Stats]
        ) -> DataFrame[Feature]:
            """Match each boat in ``entries`` to its racer's mean score in ``racer_stats``."""
            return entries.join(racer_stats, on="racer_id").select(
                "race_id", "boat_no", "mean_score"
            )

        @polars_table(*producer, metadata=details)
        def racer_stats(self, racers: DataFrame[Racer]) -> DataFrame[Stats]:
            """Return one mean per racer from the scores in ``racers``."""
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


def test_inherited_schema_inspection_needs_no_data_or_instance() -> None:
    """Read inherited input and method models without instantiating the hub or loading rows."""

    class Parent(DataHub):
        """Declare a fixed root and a method using the same module-level model."""

        rows: Annotated[DataFrame[Entry], Root(metadata=TableMetadata(description="Entries"))]

        @fixed_table("rows")
        def load(self) -> pl.DataFrame:
            """Fail if schema inspection tries to fetch the fixed root."""
            pytest.fail("must not load fixed tables")

        @polars_table()
        def output(self, rows: DataFrame[Entry]) -> DataFrame[Entry]:
            """Return rows under the same model as the fixed input."""
            return rows

    class Child(Parent):
        """Expose the parent's models through the subclass."""

        def __init__(self) -> None:
            """Fail if inspecting inherited declarations constructs a hub."""
            pytest.fail("must not instantiate the hub")

    assert Child.get_schema("rows") is Entry
    assert Child.get_schema("output", argument="rows") is Entry
    assert Child.get_schema("output") is Entry
    assert get_datahub_metadata(Child)["tables"][0]["metadata"]["description"] == "Entries"


def test_reject_non_model_parameter_on_pandera_dataframe():
    """Reject a Pandera frame parameterized with a scalar type at class definition time."""
    with pytest.raises(TypeError, match="DataFrameModel"):

        class Invalid(DataHub):
            """Use a string type where the root annotation requires a model class."""

            rows: Annotated[DataFrame[str], Root(metadata=None)]


@pytest.mark.parametrize("data", [{"racer_id": [1]}, {"racer_id": [1], "score": ["bad"]}])
def test_invalid_argument_stops_before_the_method_and_preserves_the_cause(data):
    """Keep the Pandera error when data has a missing or mistyped score column."""

    class Hub(RowsHub):
        """Require the Racer model only where the method consumes the extra input."""

        @polars_table()
        def stats(self, source: DataFrame[Racer]) -> pl.DataFrame:
            """Fail if an invalid source reaches the method body."""
            pytest.fail("method must not receive invalid data")

    assert Hub.get_schema("stats") is None
    with pytest.raises(SchemaValidationError, match="Hub.stats argument 'source'.*Racer") as error:
        Hub().execute(rows=pl.DataFrame(), source=pl.DataFrame(data))
    assert isinstance(error.value.__cause__, SchemaError)
    assert "score" in str(error.value.__cause__)


def test_invalid_return_is_not_registered_or_sent_to_consumers():
    """Reject an incomplete result on both call paths before it can reach a consumer."""

    class Hub(RowsHub):
        """Require the producer to supply a mean score that the raw rows lack."""

        @polars_table()
        def racer_stats(self, rows) -> DataFrame[Stats]:
            """Return rows unchanged so only the return model catches the missing column."""
            return rows

        @polars_table()
        def features(self, racer_stats):
            """Fail if the invalid ``racer_stats`` result reaches a dependent step."""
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
        """Join on the original IDs and require unique values without a Pandera model."""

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
        """Read one frame through two parameters with different conversion rules."""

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


def test_standalone_table_checks_omitted_arguments() -> None:
    """A direct call must convert a default frame just as it converts an explicit one."""
    default = pl.DataFrame({"id": ["01"]})

    @polars_table()
    def codes(rows: DataFrame[Ids] = default) -> pl.DataFrame:
        """Return rows so the argument conversion is visible without a return model."""
        return rows

    assert codes().item() == 1


def test_same_model_on_multiple_arguments_reports_only_the_failed_argument() -> None:
    """Identify a bad lookup even though both arguments and the result declare Ids."""

    @polars_table()
    def combine(rows: DataFrame[Ids], lookup: DataFrame[Ids]) -> DataFrame[Ids]:
        """Append the converted lookup IDs to rows."""
        return rows.vstack(lookup)

    with pytest.raises(SchemaValidationError, match="combine argument 'lookup'.*Ids") as error:
        combine(pl.DataFrame({"id": ["1"]}), lookup=pl.DataFrame({"id": ["bad"]}))
    assert "argument 'rows'" not in str(error.value)


def test_typed_table_requires_a_frame_before_return_validation() -> None:
    """Keep the table return error when the advertised Pandera model receives no frame."""

    @polars_table()
    def missing() -> DataFrame[Ids]:
        """Violate the table contract by returning None."""
        return None

    with pytest.raises(InvalidReturnValueError, match="missing"):
        missing()


def test_manual_pandera_failure_is_distinct_from_the_return_check() -> None:
    """A check in the method body must not be reported as a failed return model."""

    @polars_table()
    def checked(rows: DataFrame[Ids]) -> DataFrame[Ids]:
        """Check the supplied rows against an additional model before returning them."""
        Racer.validate(rows)
        return rows

    with pytest.raises(SchemaValidationError, match="inside .*checked") as error:
        checked(pl.DataFrame({"id": [1]}))
    assert isinstance(error.value.__cause__, SchemaError)


def test_prepared_fixed_root_is_validated_and_coerced_on_each_run():
    """Revalidate each prepared root, even after a failure, while retaining the cached raw data."""
    values = iter(["1", "bad", "3"])

    class Hub(DataHub):
        """Cache a raw frame that satisfies the root model only after preparation."""

        rows: Annotated[DataFrame[Ids], Root(metadata=None)]

        @fixed_table("rows", cache=True)
        def load(self):
            """Supply a raw column that must survive repeated uses of the cache."""
            return pl.DataFrame({"raw": ["original"]})

        @prepare_input("rows")
        def prepare(self, rows):
            """Check that ``rows`` still contains raw data and return the next ID to validate."""
            assert rows.columns == ["raw"]
            return rows.select(id=pl.lit(next(values)))

    hub = Hub()
    assert hub.execute().rows() == [(1,)]
    assert hub.root_df.schema["id"] == pl.Int64
    with pytest.raises(SchemaValidationError, match="input 'rows'"):
        hub.execute()
    assert hub.execute().rows() == [(3,)]
    assert hub.load().columns == ["raw"]


def test_shared_inputs_keep_their_metadata_and_original_values() -> None:
    """Convert both uses of a shared frame while preserving the caller's raw node."""

    class Hub(DataHub):
        """Pass the same frame through two input names and successive uses of one model."""

        rows: Annotated[DataFrame[Ids], Root(metadata=None)]
        lookup: Annotated[DataFrame[Ids], Input(metadata=None)]

        @polars_table()
        def first(self, rows: DataFrame[Ids]) -> DataFrame[Ids]:
            """Return rows under the same model as the argument and root."""
            return rows

        @polars_table()
        def second(self, first: DataFrame[Ids], lookup: DataFrame[Ids]) -> pl.DataFrame:
            """Stack ``first`` and ``lookup`` to expose both uses of the validated input."""
            return first.vstack(lookup)

    data = pl.DataFrame({"id": ["2"]})
    node = DataNode(data, None, None, "lookup", metadata=TableMetadata(description="Raw"))
    hub = Hub()
    hub.execute(node, rows=data)
    assert hub.get("second").table.rows() == [(2,), (2,)]
    assert hub.get("lookup").metadata is node.metadata
    assert node.table.item() == "2"
    assert hub.first(data).item() == 2


def test_return_model_checks_the_same_frame_again_after_the_method() -> None:
    """Reject an invalid result even when the method returns its argument by identity."""

    class Hub(RowsHub):
        """Use the same column requirements on both sides of a method."""

        @polars_table()
        def result(self, rows: DataFrame[Racer]) -> DataFrame[Racer]:
            """Remove the required score from rows in place to keep the frame's identity."""
            rows.drop_in_place("score")
            return rows

    hub = Hub()
    for call in (hub.result, hub.execute):
        with pytest.raises(SchemaValidationError, match="result return value.*Racer.*score"):
            call(rows=pl.DataFrame({"racer_id": [1], "score": [2.0]}))
    with pytest.raises(KeyError):
        hub.get("result")


def test_direct_calls_return_the_filtered_frame_without_registering_it() -> None:
    """The model can remove columns before returning to a direct caller or a consumer."""

    class Hub(RowsHub):
        """Filter method results while leaving the root's columns available."""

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
    """Keep the producer's string ID when a consumer requests the same value as an integer."""

    class Hub(RowsHub):
        """Apply two different models to the same intermediate frame in one run."""

        @polars_table()
        def source(self, rows) -> DataFrame[TextIds]:
            """Return the original rows with a string ID for later inspection."""
            return rows

        @polars_table("id", join="left")
        def result(self, source: DataFrame[Ids]):
            """Return the numeric ID from ``source`` alongside a string key for the root join."""
            return source.select(id=pl.col("id").cast(pl.String), numeric=pl.col("id"))

    hub = Hub()
    assert hub.execute(rows=pl.DataFrame({"id": ["2"]})).rows() == [("2", 2)]
    assert hub.get("source").table.item() == "2"


def test_join_uses_coerced_output_and_rejects_duplicate_keys_after_conversion() -> None:
    """Coercing two distinct strings to the same integer violates a unique key."""

    class Hub(RowsHub):
        """Require uniqueness on the converted IDs used in the join."""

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
        """Join on converted IDs without imposing a uniqueness constraint."""

        @polars_table("id", join="left")
        def joined(self, source: pl.DataFrame) -> DataFrame[Ids]:
            """Return source for conversion to integer IDs."""
            return source

    result = Hub().execute(
        rows=pl.DataFrame({"id": [1]}), source=pl.DataFrame({"id": ["1", "01"]})
    )
    assert result.rows() == [(1,), (1,)]


def test_validate_unique_before_coercion() -> None:
    """Distinct strings may become identical after the raw output passes validation."""

    class Hub(RowsHub):
        """Check string IDs for duplicates before Pandera attempts to parse them."""

        @polars_table()
        @validate_unique("id")
        def codes(self, rows: pl.DataFrame) -> DataFrame[Ids]:
            """Return string IDs for checking before integer conversion."""
            return rows

    hub = Hub()
    rows = pl.DataFrame({"id": ["1", "01"]})
    assert hub.codes(rows).rows() == [(1,), (1,)]
    hub.execute(rows=rows)
    assert hub.get("codes").table.rows() == [(1,), (1,)]

    for call in (hub.execute, hub.codes):
        with pytest.raises(DuplicatedError, match="codes"):
            call(rows=pl.DataFrame({"id": ["bad", "bad"]}))


def test_validate_unique_once_per_decorator(monkeypatch: pytest.MonkeyPatch) -> None:
    """Check each constraint once on its side of the return conversion."""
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
        @validate_unique("id")
        @polars_table()
        @validate_unique("code")
        def codes(cls, rows: pl.DataFrame) -> DataFrame[Ids]:
            """Return rows for conversion to integer IDs."""
            return rows

    hub = Hub()
    rows = pl.DataFrame({"id": ["1", "2"], "code": ["A", "B"]})
    expected = [(pl.String, ("code",)), (pl.Int64, ("id",))]
    assert hub.codes(rows).rows() == [(1, "A"), (2, "B")]
    assert checks == expected

    checks.clear()
    hub.execute(rows=rows)
    assert checks == expected

    checks.clear()
    with pytest.raises(DuplicatedError, match="codes"):
        hub.execute(rows=pl.DataFrame({"id": ["1", "01"], "code": ["A", "B"]}))
    assert checks == expected


def test_outer_validate_unique_follows_conversion_and_join_key_checks() -> None:
    """Both call paths convert IDs, check join columns, then check uniqueness."""

    class Hub(RowsHub):
        """Require integer IDs in the registered result."""

        @validate_unique("id")
        @polars_table("code", join="left")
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


def test_skipped_steps_and_order_only_constraints_do_not_validate_arguments():
    """A skipped step's input model must not constrain later steps that use the same rows."""

    class Hub(RowsHub):
        """Schedule an unavailable optional step before an independent branch."""

        @polars_optional_table(0)
        def optional(self, rows: DataFrame[Entry], missing) -> DataFrame[Stats]:
            """Fail if rows reach this step despite the missing dependency."""
            pytest.fail("optional step must be skipped")

        @polars_table(1)
        def result(self, rows):
            """Return rows without consuming the earlier optional result."""
            return rows

        @polars_table()
        def last(self, result):
            """Pass ``result`` through a step whose order is inferred."""
            return result

    hub = Hub()
    assert hub.execute(rows=pl.DataFrame({"id": [1]})).rows() == [(1,)]
    assert isinstance(hub.get("optional"), EmptyDataNode)
