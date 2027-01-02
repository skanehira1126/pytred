# Decorators

## Table methods

Import `polars_table` from `pytred.decorators`. A decorated method returns a
Polars DataFrame and produces a table named after the method. Its parameters
name inputs or generated tables. When every method has a number, inherited
tables run first, then local tables in numeric order, breaking ties by name.

| Argument | Contract |
| --- | --- |
| `order` | Nonnegative integer. Optional in pytred 1.3.0+. |
| `*keys` | Positional column names, including multiple names for a composite key. Required for keyed joins; omit for `join=None` or `"cross"`. |
| `join=None` | Keep the result as an intermediate dependency. To join it to the root, choose `inner`, `left`, `right`, `full`, `semi`, `anti`, or `cross`. Availability also depends on the installed Polars version. |
| `is_optional=False` | Missing or skipped dependencies raise `TableNotFoundError`. With `True`, skip the method and register an `EmptyDataNode`. An empty DataFrame is an available dependency; exceptions raised inside the method are not suppressed. |
| `metadata=None` | Optional `TableMetadata` describing the generated table; see [metadata definitions](usage-guide.md#define-table-metadata). |

In 1.3.0+, use `@polars_table()` or `@polars_table("id", join="left")` on
any step to resolve the entire hub at class definition. Arguments define
dependencies. Numbered steps keep their relative order, parent groups first.
Ready steps run before the steps they unlock, even across subclasses.
A child can supply a table required by a parent step.
Inspect `Hub.registered_tables_order` without running the hub. Joins follow
that order. Number order-sensitive joins explicitly, especially when a
`right` or `full` join could bring back rows excluded by a previous join.

A non-DataFrame return raises `InvalidReturnValueError` and missing key columns
raise `ValueError`. Non-fixed `Root`/`Input` fields must still be
supplied even if used only by an optional method. For an optional runtime
lookup, leave it undeclared and supply it when available.

`polars_optional_table` from `pytred.decorators.polars` is
`polars_table` with `is_optional=True` preset. Existing code may also use
`table(engine="polars", order=..., ...)` from `pytred.decorators`, which
does not expose `is_optional` or `metadata`.
Use `polars_table` for the full set of options.

With pytred 1.2.0+, annotate the parameters and return types of table methods
and input hooks. The decorators preserve these signatures so type checkers
can catch incorrect arguments on direct calls.

## Output uniqueness

In pytred 1.3.0+, repeated join keys are allowed. Import `validate_unique`
from `pytred.decorators` and add `@validate_unique("id", "day")` to reject
duplicate output combinations with `DuplicatedError`.
Choose columns independently of the join, including on intermediate tables.
Place it above the table decorator to check the result after any Pandera
return conversion, or below it to check the original output before conversion.
Each check runs once, including on direct calls.

For 1.2.0, `is_validate_unique` checks join keys and defaults to `True` on
`polars_table` and `False` on `table`. When upgrading, remove this argument and
add `@validate_unique` with the join columns wherever the check was enabled.

## Fixed tables

In pytred 1.2.0+, use `@fixed_table("master")` to load a declared root or
lookup table on each run. Set `cache=True` to reuse the first valid raw
DataFrame on the same hub instance. Earlier versions require the caller
to supply the declared field on each run.

```python
from typing import Annotated

import polars as pl

from pytred import DataHub
from pytred._types import Root
from pytred.decorators import fixed_table


class Codes(DataHub):
    master: Annotated[pl.DataFrame, Root(metadata=None)]

    @fixed_table("master", cache=True)
    def load_master(self) -> pl.DataFrame:
        return pl.DataFrame({"code": ["A", "B"]})


hub = Codes()
output = hub.execute()
assert output["code"].to_list() == ["A", "B"]
```

Use `Input(metadata=...)` for a non-root lookup. Each declared field can have
one getter taking only `self`, including inherited getters. Omit the field
from `execute()`. Use its declared name (`master`) in hooks and processing
methods. Validation and preparation run on every batch. Direct calls to
`hub.load_master()` share the cache and return the raw frame. Treat it as
read-only. Use `hub.get("master").table` for the prepared input from the run.
If the getter raises or returns an invalid value, the next call retries.

## Validate and prepare inputs

Import `validate_raw_inputs` and `prepare_input` from
`pytred.decorators.polars`. The execution sequence is:

1. Register inputs and check required declarations.
2. Run all `@validate_raw_inputs` methods on raw inputs.
3. Run `@prepare_input("target")` methods on raw inputs, then register their replacements together.
4. Validate prepared inputs annotated with [Pandera](usage-guide.md#pandera-schemas) models.
5. Run table methods, join tables, call `post_step(df)`, and apply the output filter.

Validator parameters name raw inputs. Return `None` on success; raise an
exception to stop execution. A prepare hook also names its raw dependencies
in its parameters and returns a DataFrame replacing the named target. It may
read several inputs, including inputs other than its target.

```python
from typing import Annotated

import polars as pl

from pytred import DataHub
from pytred._types import Root
from pytred.decorators.polars import prepare_input, validate_raw_inputs


class CleanOrders(DataHub):
    orders: Annotated[pl.DataFrame, Root(metadata=None)]

    @validate_raw_inputs
    def check_amounts(self, orders):
        if orders["amount"].null_count():
            raise ValueError("amount must not contain nulls")

    @prepare_input("orders")
    def cast_amounts(self, orders):
        return orders.with_columns(amount=pl.col("amount").cast(pl.Float64))


output = CleanOrders().execute(orders=pl.DataFrame({"amount": [1, 2]}))
# output contains amount=[1.0, 2.0] with dtype Float64.
```

All prepare hooks see the original frames, not other hooks' replacements.
Only one hook may prepare a given target. Targets and dependencies must be
present in the current run; they cannot refer to generated tables. Replacements
preserve the input DataNode's join settings and metadata. Empty DataFrames are
valid; other return types raise `InvalidReturnValueError` before any replacement
is registered. On validation or preparation failure, registered raw inputs
remain inspectable with `hub.get(name).table`.

Treat input frames as read-only and return new frames: in-place mutation can
affect other hooks and the caller. For class methods, put `@classmethod` above
the pytred decorator.
