# Build a pipeline

Start with the [first pipeline](../getting-started.md) if you have not yet run
pytred. Use the patterns below to extend it.

## Reuse an intermediate table

When numbering every step, give each producer a lower order than its consumers.
Method parameter names refer to input tables or earlier method results. A step
with no join remains available to later steps without adding columns to the output.

```python
from typing import Annotated

import polars as pl

from pytred import DataHub
from pytred._types import Input, Root
from pytred.decorators import polars_table


class OrderFeatures(DataHub):
    customers: Annotated[pl.DataFrame, Root(metadata=None)]
    orders: Annotated[pl.DataFrame, Input(metadata=None)]

    @polars_table(0)
    def paid(self, orders):
        return orders.filter(pl.col("paid"))

    @polars_table(1, "id", join="left")
    def totals(self, paid):
        return paid.group_by("id").agg(total=pl.col("amount").sum())


hub = OrderFeatures()
result = hub.execute(
    customers=pl.DataFrame({"id": [1, 2]}),
    orders=pl.DataFrame({
        "id": [1, 1, 2],
        "amount": [10, 20, 30],
        "paid": [True, True, False],
    }),
)
# Rows (id, total): (1, 30), (2, null).
```

`paid` is an intermediate table; only `totals` joins the root. Inspect either
with `hub.get("paid").table` or `hub.get("totals").table` after execution.

## Resolve execution order

In pytred 1.3.0+, insert a step between two numbered methods without changing
their numbers. Here `features` needs `racer_stats`, which needs `clean`.
Only `features` joins the root.

```python
from typing import Annotated

import polars as pl

from pytred import DataHub
from pytred._types import Input, Root
from pytred.decorators import polars_table


class RaceHub(DataHub):
    entries: Annotated[pl.DataFrame, Root(metadata=None)]
    racers: Annotated[pl.DataFrame, Input(metadata=None)]

    @polars_table(0)
    def clean(self, racers):
        return racers.select("racer_id", "score")

    @polars_table(1, "race_id", "boat_no", join="left")
    def features(self, entries, racer_stats):
        return entries.join(racer_stats, on="racer_id", how="left").select(
            "race_id", "boat_no", "mean_score"
        )

    @polars_table()
    def racer_stats(self, clean):
        return clean.group_by("racer_id").agg(mean_score=pl.col("score").mean())


assert RaceHub.registered_tables_order == {"clean": 0, "racer_stats": 1, "features": 2}
hub = RaceHub()
result = hub.execute(
    entries=pl.DataFrame({"race_id": [7], "boat_no": [1], "racer_id": [9]}),
    racers=pl.DataFrame({"racer_id": [9, 9], "score": [2.0, 4.0]}),
)
assert hub.get("racer_stats").table.rows() == [(9, 3.0)]
assert result.rows() == [(7, 1, 9, 3.0)]
```

To omit every number, change `clean` to `@polars_table()` and `features` to
`@polars_table("race_id", "boat_no", join="left")`. The same dependencies
give the same result. The first string is part of the join key.
To specify the columns these methods need and return, see
[Type and validate tables](schemas.md).

Omitting even one number, including in a parent, resolves the entire pipeline
at class definition. Smaller numbers precede larger ones within each class.
Numbered parent steps precede numbered child steps. Equal numbers allow
dependencies to decide. A parent step can use a table produced by its child.

Pytred registers parent methods first, alphabetically within each class.
`TopologicalSorter.static_order()` schedules all currently ready steps before
those they unlock. For example, if parent step `b` needs `a` and child step
`c` is independent, omitting all numbers gives `a → c → b`.
A cycle or conflicting numbers raise `ValueError` with the path. Check
`registered_tables_order` or `pytred metadata` without loading any data.

### When join order matters

Joins follow execution order, excluding skipped steps and `join=None`.
For a root and results with IDs `[1, 2]` and eligible IDs `[1]`, joining
results with `right` and then eligible IDs with `semi` leaves `[1]`.
Reversing them brings ID 2 back. To keep just ID 1, give results
`@polars_table(0, "id", join="right")` and eligibility
`@polars_table(1, "id", join="semi")`. Other steps can stay unnumbered.
Join keys do not establish dependencies. If a method needs another table's
columns, accept that table as a parameter and join inside the method.
Use `post_step()` with `select()` to set the final column order.

## Use a fixed table

To process several batches against the same code master, declare `master`
as the `Root` field. Give its name to `@fixed_table("master", cache=True)` and
pass only the batch to `execute()`.

```python
from typing import Annotated

import polars as pl

from pytred import DataHub
from pytred._types import Input, Root
from pytred.decorators import fixed_table, polars_table


class ByCode(DataHub):
    master: Annotated[pl.DataFrame, Root(metadata=None)]
    rows: Annotated[pl.DataFrame, Input(metadata=None)]

    @fixed_table("master", cache=True)
    def load_master(self) -> pl.DataFrame:
        return pl.DataFrame({"code": ["A", "B"]})

    @polars_table(0, "code", join="left")
    def totals(self, rows):
        return rows.group_by("code").agg(total=pl.col("amount").sum())


hub = ByCode()
first = hub.execute(rows=pl.DataFrame({"code": ["A", "A"], "amount": [2, 3]}))
second = hub.execute(rows=pl.DataFrame({"code": ["B"], "amount": [7]}))
assert first.sort("code").rows() == [("A", 5), ("B", None)]
assert second.sort("code").rows() == [("A", None), ("B", 7)]
```

Use `@fixed_table("master")` to load a fresh DataFrame on each run.
With `cache=True`, each hub instance reuses the first raw DataFrame returned
by the method. A failed load or an invalid return value leaves the cache
empty so the next call can retry.

The method takes only `self`. Use the declared field name (`master`) in
hooks and processing steps. Two distinct methods targeting the same field
raise `ValueError`, including inherited methods. Passing that field to
`execute()` also raises `ValueError`.

Validation and preparation run on every batch. Treat raw inputs as read-only.
Use `hub.get("master").table` to inspect the prepared table for the current
run. Calling `hub.load_master()` directly returns the raw DataFrame and
follows the same cache setting as `execute()`.

Use the same decorator for an `Input` that needs validation or preparation.
For an intermediate lookup that needs neither, a `@polars_table(0)` method
taking only `self` can load it during processing.

## Choose joins and output rows

Set `join="left"` to keep root rows, or choose another supported Polars join
strategy. The method must return all declared join columns. Repeated keys
can multiply rows in the joined result.

Use `join="full"` for a full outer join.
Omit keys for `join=None` and `join="cross"`.

To filter the final result, pass `filter=pl.col("total").is_not_null()` to
`execute(...)`. This runs after all joins and `post_step()`. Override
[`post_step`](../api_reference/data_hub.md) when you need a final transformation
of the joined DataFrame.

### Check output uniqueness

In pytred 1.3.0+, add `@validate_unique` to check a method's **returned table**.
Choose the columns that identify one output row, independently of the join.
Here each customer can have multiple days, but only one total per day.

```python
import polars as pl

from pytred.decorators import polars_table, validate_unique


@validate_unique("id", "day")
@polars_table("id", join="left")
def daily_totals(orders: pl.DataFrame) -> pl.DataFrame:
    return orders.group_by("id", "day").agg(total=pl.col("amount").sum())


orders = pl.DataFrame({"id": [1, 1, 1], "day": [1, 1, 2], "amount": [2, 3, 7]})
assert daily_totals(orders).sort("day").rows() == [(1, 1, 5), (1, 2, 7)]
```

Each `@validate_unique` checks its keys once. Its position determines which
output it sees, both during `execute()` and on direct calls.

| Position relative to the table decorator | Output checked |
| --- | --- |
| Above | The result after [Pandera conversion](schemas.md#when-validation-runs) and join column checks |
| Below | The method's original return value before conversion and join column checks |

To require two columns to be unique individually, stack one `@validate_unique`
per column. A missing column raises `ValueError` and
a repeated combination raises `DuplicatedError`. Inputs and the final joined
result are outside the scope of this check.

**Migrating from 1.2.0** — Remove `is_validate_unique` from table decorators.
To preserve the previous default for `@polars_table` and `@polars_optional_table`,
add `@validate_unique` with the join columns. Do the same for `@table` if you
previously passed `True`. If you allowed duplicates, simply remove the argument.

## Join a precomputed table

Pass a `DataNode` positionally when a table already has a name, keys, and join
settings. Supply a non-fixed root by keyword.

```python
from typing import Annotated

import polars as pl

from pytred import DataHub, DataNode
from pytred._types import Input, Root


class JoinedScores(DataHub):
    rows: Annotated[pl.DataFrame, Root(metadata=None)]
    scores: Annotated[pl.DataFrame, Input(metadata=None)]


scores = DataNode(
    table=pl.DataFrame({"id": [1], "score": [7]}),
    keys=("id",), join="left", name="scores",
)
result = JoinedScores().execute(scores, rows=pl.DataFrame({"id": [1, 2]}))
# Rows (id, score): (1, 7), (2, null).
```

Passing `scores=some_dataframe` instead makes the table available to methods
without joining it automatically. A positional node retains its own metadata
and join settings.

## Validate and prepare inputs

Use `@validate_raw_inputs` for checks that should stop a run on invalid input,
and `@prepare_input("input_name")` to replace an input with a prepared DataFrame.
Import both from `pytred.decorators.polars`. Validators run first. Prepare hooks read
raw inputs and their replacements are applied together before processing steps.
See [decorator parameters](../api_reference/decorators.md).

## Make a step optional

Set `is_optional=True` on a table method to skip it when a dependency is missing
or was skipped. An `Input` declaration still requires that table on every run.
For a dependency that may be absent, leave it undeclared and supply it as an
additional named DataFrame only when available.

To require a computed table, use `hub.get("totals", allow_skipped=False)`.
This returns a `DataNode` or raises `TableNotFoundError` if the step was skipped.
An empty DataFrame is still a computed table. The default `allow_skipped=True`
returns an `EmptyDataNode` for skipped steps; an unregistered name raises
`KeyError` in either mode.

## Extend a pipeline

Subclass a single existing hub to append tables. Give each new table a fresh
method name. Inherited table methods, fixed tables and input hooks cannot be shadowed.
When every step is numbered, inherited tables run and join first. Within the subclass,
`@polars_table(order, ...)` orders its own tables, so numbering can restart at
zero. Ties run in alphabetical order. For unnumbered steps, see
[execution order](#resolve-execution-order). The final joins are followed by
one call to `post_step()`.

## Combine pipelines

Construct a child hub and call its `execute()` inside a parent processing method.
Pass the intermediate DataFrame under the child's declared root name and supply
its other required inputs. Each hub keeps its own run state.
