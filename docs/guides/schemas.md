# Type and validate tables

pytred 1.3.0+ installs Pandera with Polars support. Keep `pl.DataFrame` for
tables without a schema. Use `pandera.typing.polars.DataFrame[Model]` where
you want to specify columns, types or constraints. Method parameter names
still identify the tables. The same annotations work with any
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

`get_schema()` reads the class definition without loading inputs, including
fixed tables. Define models at module scope so deferred annotations can
resolve them when the hub class is defined. `cast` tells the type checker
which model a Polars operation returns. It performs no conversion or checks.
Pandera validation is off by default. Join columns must still exist and
[`@validate_unique`](pipelines.md#check-output-uniqueness) still checks method outputs.

## Enable runtime checks

Continue with the same definitions. Set `validate_schemas=True` on the hub
or a subclass. Subclasses inherit the setting and can override it with
`validate_schemas=False`.

```python
from pytred.exceptions import SchemaValidationError


class CheckedRaceHub(RaceHub, validate_schemas=True):
    pass


checked = CheckedRaceHub()
assert checked.execute(entries=entries, racers=racers).rows() == [(7, 1, 9, 3.0)]
try:
    checked.execute(entries=entries, racers=racers.with_columns(score=-1.0))
except SchemaValidationError as error:
    print(error)  # CheckedRaceHub input 'racers' failed Racer validation ...
```

| Annotation | When checked | Where the validated frame is used |
| --- | --- | --- |
| `Root` or `Input` field | After raw validators and all `@prepare_input` replacements | Registered input for this run, including the root |
| Method parameter | Before calling a runnable method | Only that argument, so each consumer can request its own model |
| Return value | Before registration and downstream processing | Stored result, later arguments and joins |

For example, returning a table without `mean_score` from `racer_stats`
raises `SchemaValidationError` at that return value. `features` never runs.
The error names the boundary and model. Its `__cause__` holds the original
error. The joined output is outside the scope of these checks.

When a return schema is enabled, Pandera validates and converts the result
first. Pytred then checks the join columns and runs each `@validate_unique`
check once before registering the table. For example, `"1"` and `"01"` both
become `1` when converted to integers, so `@validate_unique("id")` rejects
that result. Without a return schema or on direct calls, the checks run
once on the method's original output.

The fixed-table cache retains the raw frame.
Within one run, pytred reuses the validated result for the same frame
object and model. Treat frames as read-only. A replacement frame, a different
model or the next run triggers a fresh check. Skipped steps and direct
method calls bypass hub validation.

[Table and column metadata](../api_reference/metadata.md) remain available
for descriptions, roles, units and other context. You can define them
alongside schemas without repeating the model's checks in metadata.
