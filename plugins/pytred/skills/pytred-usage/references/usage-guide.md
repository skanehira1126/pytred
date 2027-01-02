# Pytred Usage Guide

## Core Model

Define each pipeline as a subclass of `DataHub`. Construct the hub
without input tables. Call `hub.execute(...)` or `hub(...)` with the tables
for that run.

- Declare one `Root` and any other required `Input` tables with
  `Annotated`. Use `metadata=None` when there is no metadata. Supply every
  field without a fixed table on each run, even if only an optional method uses it. For inputs
  loaded by the hub, see [Fixed tables](decorators.md#fixed-tables).
- Pass a non-fixed root as a named Polars DataFrame. Additional named DataFrames
  become dependencies with `join=None`. Positional DataNodes carry their own
  names, keys and join strategies.
- A method decorated with `@polars_table` produces one table named after the
  method. Its parameter names refer to inputs or earlier results. Put producers
  before consumers or use [automatic ordering](decorators.md#table-methods) in 1.3.0+.
- To extend an existing hub, subclass one hub and give each added table a fresh
  method name. The subclass can restart numbering at zero and read inherited
  intermediate tables. Hub inheritance
  requires pytred 1.1.0 or later.
- A non-None join adds the table to the root. A table with `join=None` stays
  available for later methods. The optional `filter=pl.Expr` runs after the joins
  and `post_step()`.
- Each call clears the previous run's results. If a method raises, tables
  registered before the error in this run are still available through
  `hub.get(name)`. See [Inspect and Debug](#inspect-and-debug) for skipped steps.

## Build a Reusable Pipeline Class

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

    @polars_table(1, "customer_id", join="left")
    def totals(self, paid):
        return paid.group_by("customer_id").agg(total=pl.col("amount").sum())


hub = OrderFeatures()
output = hub.execute(
    customers=pl.DataFrame({"customer_id": [1, 2]}),
    orders=pl.DataFrame({
        "customer_id": [1, 1, 2],
        "amount": [10, 20, 30],
        "paid": [True, True, False],
    }),
    filter=pl.col("total").is_not_null(),
)
# output contains one row: customer_id=1, total=30.
```

A child pipeline can be constructed alongside its parent. In the parent method,
call the child's `execute()` and pass the desired intermediate DataFrame under
the child's root name. The child has its own inputs and run state.

## Compose Existing Tables with DataNode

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
output = JoinedScores().execute(scores, rows=pl.DataFrame({"id": [1, 2]}))
# Rows (id, score): (1, 7), (2, null).
```

The positional node supplies the declared name `scores`. Passing a DataFrame
as `scores=...` would make it available as a dependency with no join.

## Define Table Metadata

Use `Root(metadata=...)` or `Input(metadata=...)` for input metadata, the
decorator's `metadata` argument for a generated table, and the class keyword
`metadata` for the final output.

```python
from typing import Annotated

import polars as pl

from pytred import DataHub
from pytred._types import Root
from pytred.decorators import polars_table
from pytred.helpers.metadata import get_datahub_metadata
from pytred.metadata import ColumnMetadata, TableMetadata


scores_metadata = TableMetadata(description="Scored orders")


class Scores(DataHub, metadata=scores_metadata):
    orders: Annotated[pl.DataFrame, Root(metadata=TableMetadata(primary_key=("id",)))]

    @polars_table(0, "id", join="left", metadata=TableMetadata(
        columns=(ColumnMetadata(name="score", description="Twice the amount"),),
    ))
    def scores(self, orders):
        return orders.select("id", score=pl.col("amount") * 2)


definitions = get_datahub_metadata(Scores)
```

A subclass inherits the final output metadata when it omits the class keyword.
Pass `metadata=None` to clear it or supply a new definition to replace it.
To describe an additional output column, derive a definition explicitly:

```python
from datetime import date


class RankedScores(Scores, metadata=scores_metadata.update(
    updated_on=date(2026, 11, 22),
    columns=(ColumnMetadata(name="rank", description="Descending score rank"),),
)):
    @polars_table(0, "id", join="left")
    def ranks(self, scores):
        return scores.select("id", rank=pl.col("score").rank(descending=True))
```

`TableMetadata.update()` (pytred 1.1.0+) requires an update date and returns a new definition.
It appends columns in order and rejects duplicate names. Supplied `description`,
`roles`, `grain`, and `primary_key` replace their previous values. Omitted fields
keep theirs.

Metadata describes tables and columns independently of the values supplied at
runtime. A supplied DataNode retains its own metadata. CLI inspection and the
input nodes in the viewer use the class declarations. See the [CLI guide](cli-guide.md).

## Pandera schemas

pytred 1.3.0+ includes Pandera. Use `pl.DataFrame` for untyped tables.
For typed inputs, method arguments and return values, use the Polars
`DataFrame` from Pandera. Define models at module scope before the hub or
standalone function. `@polars_table` resolves annotations when it decorates
the function, even with `from __future__ import annotations`. Inside `MyHub`,
use the module-level `DataFrame[UserSchema]` and leave `self` unannotated
to avoid referring to `MyHub` before its name is bound.

```python
from typing import Annotated

import pandera.polars as pa
from pandera.typing.polars import DataFrame
import polars as pl

from pytred import DataHub
from pytred._types import Root
from pytred.decorators import polars_table


class Scores(pa.DataFrameModel):
    score: float = pa.Field(ge=0)


class ScoreHub(DataHub):
    rows: Annotated[DataFrame[Scores], Root(metadata=None)]

    @polars_table()
    def accepted(self, rows: DataFrame[Scores]) -> DataFrame[Scores]:
        return rows


assert ScoreHub.get_schema("accepted", argument="rows") is Scores
assert ScoreHub.get_schema("accepted") is Scores
assert ScoreHub().execute(rows=pl.DataFrame({"score": [2.0]})).rows() == [(2.0,)]
```

Each `DataFrame[Model]` annotation triggers validation automatically. Use
`pl.DataFrame` to skip Pandera for a particular value. Method arguments and
returns can also be unannotated. Direct calls validate the method's arguments
and return value. During `execute()`, input models apply after preparation.
Converted inputs and method results are stored for this run. A consumer's
argument model applies only to that call. The table decorator uses Pandera's
`check_types` internally. It checks each annotated argument and return value
independently, even when a producer and consumer declare the same model.
Treat shared frames as read-only.

Check `SchemaValidationError.__cause__` for the underlying error. A failed
return check stops execution before registration. Skipped steps and the
final joined result bypass hub schema checks.

## Inspect and Debug

Use `hub.get(name)` on the instance that ran the pipeline. In pytred 1.2.0+,
use `hub.get(name, allow_skipped=False).table` when the caller requires a
DataFrame. The strict call narrows the return type to `DataNode`.

| State in this run | `hub.get(name)` | `hub.get(name, allow_skipped=False)` |
| --- | --- | --- |
| Registered input or computed result, including zero rows | `DataNode` | `DataNode` |
| Skipped optional step | `EmptyDataNode` | Raises `TableNotFoundError` |
| Name absent from this run | Raises `KeyError` | Raises `KeyError` |

For code that also runs on pytred 1.0 or 1.1, check
`isinstance(node, DataNode)` before reading `node.table` on an optional result.

- For a missing required input error, compare the non-fixed `Root` and `Input` fields
  with the supplied names, including names supplied by DataNodes.
- For a missing method dependency, check the spelling and the producer's order.
  For optional-step behavior, return types, join keys, and uniqueness checks,
  read [Table methods](decorators.md#table-methods).
- For input validation or preparation failures, inspect the raw inputs with
  `hub.get(name).table` and read [Validate and prepare inputs](decorators.md#validate-and-prepare-inputs).

## Notebook Visualization

In a notebook with trusted HTML, JavaScript and sandboxed iframe support,
`display(hub)` shows a snapshot of the hub. Before execution you can inspect
declared inputs, validators, prepare hooks, processing methods and their dependencies.
Inputs marked **Validation** list their raw validators and argument names in the inspector.
Prepare hooks read raw inputs; downstream methods and joins use the prepared
tables. After `execute(...)`, the graph also includes runtime inputs and join
settings from supplied DataNodes. Taking a snapshot does not run hooks or table methods.

For a vertical layout use `display(visualize_datahub(hub, direction="TB"))`
with `visualize_datahub` from `pytred.helpers.visualize`. The package bundles
the JavaScript and CSS used for notebook interaction.

## Source Map

In a [pytred checkout](https://github.com/skanehira1126/pytred), see
`src/pytred/data_hub.py` for input registration, execution order and joins,
`src/pytred/decorators/polars.py` for table validation, and
`docs/tutorials/visualization.md` for viewer controls.
