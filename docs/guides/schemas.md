# Type and validate tables

pytred 1.3.0+ installs Pandera with Polars support. Annotate an input, method
argument or return value with `pandera.typing.polars.DataFrame[Model]` to
validate it automatically. Use `pl.DataFrame` to skip Pandera for that value.
You can also leave a method argument or return value unannotated.
Method parameter names still identify the tables. The same annotations work with any
[execution order](pipelines.md#resolve-execution-order).

## Start with annotations

Here the racers from the previous example already have clean scores.
The hub computes one mean per racer before building the features. Only the
features join the entries.

```python
from typing import Annotated, cast

import pandera.polars as pa
from pandera.typing.polars import DataFrame
import polars as pl

from pytred import DataHub
from pytred._types import Input, Root
from pytred.decorators import polars_table


class RaceEntry(pa.DataFrameModel):
    race_id: int
    boat_no: int
    racer_id: int


class Racer(pa.DataFrameModel):
    racer_id: int
    score: float = pa.Field(ge=0)


class RacerStats(pa.DataFrameModel):
    racer_id: int
    mean_score: float


class RaceFeature(pa.DataFrameModel):
    race_id: int
    boat_no: int
    mean_score: float


class RaceHub(DataHub):
    entries: Annotated[DataFrame[RaceEntry], Root(metadata=None)]
    racers: Annotated[DataFrame[Racer], Input(metadata=None)]

    @polars_table(1, "race_id", "boat_no", join="left")
    def features(
        self, entries: DataFrame[RaceEntry], racer_stats: DataFrame[RacerStats]
    ) -> DataFrame[RaceFeature]:
        joined = entries.join(racer_stats, on="racer_id", how="left")
        return cast(DataFrame[RaceFeature], joined.select("race_id", "boat_no", "mean_score"))

    @polars_table()
    def racer_stats(self, racers: DataFrame[Racer]) -> DataFrame[RacerStats]:
        stats = racers.group_by("racer_id").agg(mean_score=pl.col("score").mean())
        return cast(DataFrame[RacerStats], stats)


assert RaceHub.registered_tables_order == {"racer_stats": 0, "features": 1}
assert RaceHub.get_schema("entries") is RaceEntry
assert RaceHub.get_schema("racer_stats") is RacerStats
assert RaceHub.get_schema("features", argument="racer_stats") is RacerStats

entries = pl.DataFrame({"race_id": [7], "boat_no": [1], "racer_id": [9]})
racers = pl.DataFrame({"racer_id": [9, 9], "score": [2.0, 4.0]})
hub = RaceHub()
assert hub.execute(entries=entries, racers=racers).rows() == [(7, 1, 9, 3.0)]
assert hub.get("racer_stats").table.rows() == [(9, 3.0)]
```

`get_schema()` reads the resolved annotations without loading inputs, including
fixed tables. `cast` tells the type checker which model a Polars operation
returns. It performs no conversion or checks.

## Define models before decorating tables

`@polars_table` resolves the function's annotations and builds its checks once,
when the decorator runs. This applies to standalone functions and hub methods,
including modules that use `from __future__ import annotations`. The checks
run on every call.

Inside `class MyHub`, the name `MyHub` is still unbound. A method that uses
`DataFrame[MyHub.UserSchema]` or `self: MyHub` can therefore fail during
definition. Move `UserSchema` out of the class, define it before the hub,
and leave `self` unannotated. The example uses the imports above.

```python
class UserSchema(pa.DataFrameModel):
    user_id: int


class MyHub(DataHub):
    rows: Annotated[pl.DataFrame, Root(metadata=None)]

    @polars_table()
    def users(self, rows: DataFrame[UserSchema]) -> DataFrame[UserSchema]:
        return rows


assert MyHub.get_schema("users") is UserSchema
```

A class-local model works if Python can resolve it when the decorator runs.
Quoting a name does not defer resolution until the first call. An unresolved
reference raises `TypeError` naming the function and the missing reference.
On Python 3.11–3.13 without the future import, an unquoted name may raise
`NameError` before Python calls the decorator.

## When validation runs

Calling `hub.racer_stats(racers)` directly checks the method's argument and
return value just as `execute()` does. A direct call skips the hub's input
hooks and returns the result without registering it.

```python
from pytred.exceptions import SchemaValidationError


assert hub.racer_stats(cast(DataFrame[Racer], racers)).rows() == [(9, 3.0)]
try:
    hub.execute(entries=entries, racers=racers.with_columns(score=-1.0))
except SchemaValidationError as error:
    print(error)  # RaceHub input 'racers' failed Racer validation ...
```

| Annotation | When checked | Where the validated frame is used |
| --- | --- | --- |
| `Root` or `Input` field | After raw validators and all `@prepare_input` replacements | Registered input for this run, including the root |
| Method parameter | Before calling a runnable method | Only that argument, so each consumer can request its own model |
| Return value | Before registration and downstream processing | Stored result, later arguments and joins |

For example, returning a table without `mean_score` from `racer_stats`
raises `SchemaValidationError` at that return value. `features` never runs.
The error names the boundary and model. If a typed method also runs a manual
Pandera check that fails, the error identifies the method body. In both cases,
`__cause__` holds the original exception. The joined output is outside the
scope of these checks.

The table decorator applies the return schema before checking join columns.
The position of [`@validate_unique`](pipelines.md#check-output-uniqueness)
determines which values it checks. Suppose a method returns IDs `"1"` and
`"01"` and its return schema converts both to the integer `1`.

- Above `@polars_table`, `@validate_unique("id")` sees two identical integers
  and raises `DuplicatedError`.
- Below `@polars_table`, it sees two distinct strings. The check passes and
  the converted table contains both rows with ID `1`.

With `pl.DataFrame` or no return annotation, both positions see the original values.

Each annotation triggers an independent check. For example, Pandera checks
`RacerStats` when `racer_stats` returns and again when `features` receives
that frame. The table decorator uses Pandera's `check_types` for arguments
and return values, so you can omit a separate `@pa.check_types` decorator.
Use `pl.DataFrame` at any point where you want to skip a check.

Treat shared frames as read-only. The fixed-table cache retains the raw
frame across runs. Prepared inputs are checked on every run, and skipped
methods perform no validation.

[Table and column metadata](../api_reference/metadata.md) remain available
for descriptions, roles, units and other context. You can define them
alongside schemas without repeating the model's checks in metadata.
