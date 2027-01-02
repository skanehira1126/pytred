from functools import partial
from typing import Annotated
from typing import ForwardRef
from typing import Literal

import pandera.polars as pa
from pandera.typing.polars import DataFrame
import polars as pl
from polars.testing import assert_frame_equal
import pytest

from pytred import DataHub
from pytred._types import Root
from pytred.decorators import check_polars_join_keys
from pytred.decorators import polars_table
from pytred.decorators import table
from pytred.decorators import validate_unique
from pytred.decorators.polars import polars_optional_table
from pytred.decorators.polars import prepare_input
from pytred.exceptions import DuplicatedError
from pytred.exceptions import InvalidReturnValueError
from pytred.helpers.decorator import get_metadata
from pytred.metadata import TableMetadata


def test_unresolved_forward_ref_without_future_annotations() -> None:
    """Fail at decoration even when Python supplies a ForwardRef inside the frame type."""
    with pytest.raises(TypeError, match="lookup.*MissingSchema"):

        @polars_table()
        def lookup(rows: pl.DataFrame) -> DataFrame[ForwardRef("MissingSchema")]:
            """Return rows with an unresolved model nested in the return type."""
            return rows


def test_resolvable_class_local_model_without_future_annotations() -> None:
    """Accept a model available in the class body when Python evaluates the annotation."""

    class Hub(DataHub):
        """Declare the model before the processing method that uses it."""

        class UserSchema(pa.DataFrameModel):
            """Convert the ID so a successful validation is visible."""

            id: int = pa.Field(coerce=True)

        @polars_table()
        def users(self, rows: DataFrame[UserSchema]) -> pl.DataFrame:
            """Return rows after their ID conversion."""
            return rows

    assert Hub.get_schema("users", argument="rows") is Hub.UserSchema
    assert Hub().users(pl.DataFrame({"id": ["01"]})).item() == 1


@pytest.mark.parametrize("keys, join", [(("id",), "left"), ((), None), ((), "cross")])
def test_preserve_frame_and_metadata(keys, join):
    frame = pl.DataFrame({"id": [1], "value": [10]})

    @polars_table(2, *keys, join=join, is_optional=True)
    def table():
        return frame

    assert_frame_equal(table(), frame)
    assert get_metadata(table, "table_process_order") == 2
    assert get_metadata(table, "keys") == (keys or None)
    assert get_metadata(table, "join") == join
    assert get_metadata(table, "is_optional") is True
    assert get_metadata(table, "metadata") is None


@pytest.mark.parametrize(
    "decorate", [polars_table, polars_optional_table], ids=["regular", "optional"]
)
def test_read_table_metadata_without_execution(decorate):
    """Expose the supplied project metadata on a class method without executing it."""
    metadata = TableMetadata[Literal["feature"]](roles=("feature",))

    class Pipeline:
        @decorate(0, metadata=metadata)
        def features(self):
            pytest.fail("Reading metadata must not execute the processing method")

    assert get_metadata(Pipeline.features, "metadata") is metadata
    assert get_metadata(Pipeline().features, "metadata") is metadata


@pytest.mark.parametrize("order", [1.5, -1], ids=["non_integer", "negative"])
def test_reject_invalid_order(order):
    with pytest.raises(ValueError, match="order"):
        polars_table(order)


def test_reject_duplicate_positional_and_keyword_order():
    with pytest.raises(TypeError, match="order"):
        polars_table(1, order=0)


@pytest.mark.parametrize(
    "keys, join",
    [(("id",), None), (("id",), "cross"), ((), "left")],
    ids=["keys_without_join", "keys_for_cross_join", "join_without_keys"],
)
def test_reject_inconsistent_keys_and_join(keys, join):
    with pytest.raises(ValueError, match="keys"):
        polars_table(0, *keys, join=join)


def test_reject_non_dataframe_return():
    @polars_table(0)
    def table():
        return 1

    with pytest.raises(InvalidReturnValueError):
        table()


@pytest.mark.parametrize("order", [(0,), ()], ids=["explicit", "automatic"])
def test_reject_missing_key_column(order: tuple[int, ...]) -> None:
    """Both order modes require all key columns even without a uniqueness check."""

    @polars_table(*order, "id", "day", join="left")
    def table() -> pl.DataFrame:
        """Return a table missing the day key."""
        return pl.DataFrame({"id": [1], "value": [10]})

    with pytest.raises(ValueError, match="day"):
        table()


@pytest.mark.parametrize("order", [(0,), ()], ids=["explicit", "automatic"])
def test_uniqueness_applies_to_complete_key_and_excludes_payload_columns(
    order: tuple[int, ...],
) -> None:
    """For either order mode, repeated key combinations fail even with distinct payloads."""

    @validate_unique("id", "day")
    @polars_table(*order, "id", join="left")
    def observations(frame: pl.DataFrame) -> pl.DataFrame:
        """Return the supplied observations unchanged."""
        return frame

    distinct = pl.DataFrame({"id": [1, 1, 2], "day": [1, 2, 1], "value": [10, 20, 30]})
    assert_frame_equal(observations(distinct), distinct)

    repeated = pl.DataFrame({"id": [1], "day": [2], "value": [40]})
    with pytest.raises(DuplicatedError):
        observations(distinct.vstack(repeated))


def test_polars_table_allows_duplicate_keys_by_default() -> None:
    """A join can return several rows per key without opting into validation."""
    frame = pl.DataFrame({"id": [1, 1], "value": [10, 20]})

    @polars_table(0, "id", join="left")
    def table() -> pl.DataFrame:
        """Return two values for the same key."""
        return frame

    assert_frame_equal(table(), frame)


def test_validate_unique_requires_column_names() -> None:
    """Catch a bare decorator or a non-string column at declaration time."""
    with pytest.raises(TypeError, match="column names"):
        validate_unique(1)


def test_validate_unique_on_its_own() -> None:
    """A plain function can check its output without a table decorator."""

    @validate_unique("id")
    def checked_rows(rows: pl.DataFrame) -> pl.DataFrame:
        """Return rows with a single record per ID."""
        return rows

    with pytest.raises(DuplicatedError, match="checked_rows"):
        checked_rows(pl.DataFrame({"id": [1, 1]}))


def test_validate_unique_on_intermediate_table() -> None:
    """Check explicitly selected columns even when the result is never joined."""

    @polars_table()
    @validate_unique("code")
    def codes(frame: pl.DataFrame) -> pl.DataFrame:
        """Return the supplied lookup table unchanged."""
        return frame

    with pytest.raises(ValueError, match="code"):
        codes(pl.DataFrame({"id": [1]}))
    with pytest.raises(DuplicatedError, match="codes"):
        codes(pl.DataFrame({"code": ["a", "a"]}))


def test_generic_table_forwards_settings_and_allows_repeated_keys_by_default() -> None:
    """Generic tables keep their join settings and opt into the same key check."""

    @table("polars", 3, "id", join="inner")
    def prices(frame: pl.DataFrame) -> pl.DataFrame:
        """Return all supplied prices, including repeated IDs."""
        return frame

    frame = pl.DataFrame({"id": [1, 1], "price": [10, 20]})
    assert_frame_equal(prices(frame), frame)
    assert get_metadata(prices, "keys") == ("id",)
    assert get_metadata(prices, "join") == "inner"
    assert get_metadata(prices, "table_process_order") == 3

    @validate_unique("id")
    @table("polars", 0, "id", join="left")
    def unique_prices(frame: pl.DataFrame) -> pl.DataFrame:
        """Return the supplied prices for validation."""
        return frame

    with pytest.raises(DuplicatedError):
        unique_prices(frame)


def test_validate_unique_checks_method_output_only() -> None:
    """An aggregate can consume repeated IDs and join back to repeated root IDs."""

    class Totals(DataHub):
        """Compute one total per ID and attach it to each matching row."""

        rows: Annotated[pl.DataFrame, Root(metadata=None)]

        @validate_unique("id")
        @polars_optional_table("id", join="left")
        def totals(self, rows: pl.DataFrame) -> pl.DataFrame:
            """Sum the amounts in rows for each ID."""
            return rows.group_by("id").agg(total=pl.col("amount").sum())

    result = Totals().execute(rows=pl.DataFrame({"id": [1, 1], "amount": [2, 3]}))
    assert result["total"].to_list() == [5, 5]


@pytest.mark.parametrize(
    "engine, join, invalid_setting",
    [("unknown", "left", "engine"), ("polars", "sideways", "join")],
)
def test_generic_table_rejects_unsupported_settings(engine, join, invalid_setting):
    with pytest.raises(ValueError, match=invalid_setting):
        table(engine, 0, "id", join=join)


@pytest.mark.parametrize(
    "decorate", [polars_table, partial(table, "polars")], ids=["polars", "generic"]
)
def test_full_join_retains_matched_and_unmatched_rows_from_both_inputs(decorate):
    pytest.importorskip("polars", minversion="0.20.29", reason="Polars added full in 0.20.29")

    class Hub(DataHub):
        orders: Annotated[pl.DataFrame, Root(metadata=None)]

        @decorate(0, "id", join="full")
        def catalog(self, products):
            return products

    result = Hub().execute(
        orders=pl.DataFrame({"id": [1, 2], "order": ["a", "b"]}),
        products=pl.DataFrame({"id": [2, 3], "product": ["x", "y"]}),
    )
    assert_frame_equal(
        result.select("order", "product"),
        pl.DataFrame({"order": ["a", "b", None], "product": [None, "x", "y"]}),
        check_row_order=False,
    )


@pytest.mark.parametrize(
    "decorate", [polars_table, partial(table, "polars")], ids=["polars", "generic"]
)
def test_outer_join_is_rejected_at_declaration(decorate):
    with pytest.raises(ValueError, match="full"):
        decorate(0, "id", join="outer")


@pytest.mark.parametrize("join", [None, "inner", "left", "right", "full", "semi", "anti", "cross"])
def test_supported_join_names_can_be_used_in_generic_table_declarations(join):
    assert check_polars_join_keys(join)
    keys = () if join in (None, "cross") else ("id",)
    decorated = table("polars", 0, *keys, join=join)(lambda frame: frame)
    assert get_metadata(decorated, "join") == join


def test_metadata_lookup_distinguishes_undecorated_function_from_missing_setting():
    def clean(rows):
        return rows

    with pytest.raises(AttributeError):
        get_metadata(clean, "keys")

    prepare = prepare_input("rows")(clean)
    with pytest.raises(KeyError, match="keys"):
        get_metadata(prepare, "keys")
