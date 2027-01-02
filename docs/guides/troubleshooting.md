# Troubleshoot a run

## A required input is missing

Compare the names passed to `execute()` with the `Root` and `Input` fields.
Supply every field without a fixed table, even if only an optional step uses it.
Pass a non-fixed root by keyword. A positional `DataNode` may supply a non-root
field by its `name`. Omit [fixed tables](pipelines.md#use-a-fixed-table)
from the arguments because the hub supplies them.

## A method cannot find its dependency

Check that the method parameter matches the input or producer method name
exactly. When numbering all steps, put producers before their consumers.
With [automatic ordering](pipelines.md#resolve-execution-order), use the
cycle path in the class definition error to find a conflicting number or argument.
If a dependency is optional, check whether it or an upstream step was skipped.

## A computed column is absent from the output

A step with `join=None` produces an intermediate table only. Add a join strategy
and keys to include it in the result. Named input DataFrames also have no join;
use a processing method or a positional `DataNode` to join them.

## A join fails or changes the row count

Return every join key from the step and check key types on both sides.
Duplicate keys can multiply rows. In pytred 1.3.0+, use
[`@validate_unique("id")`](pipelines.md#check-output-uniqueness) on a method
that should produce just one row per ID. A left join preserves unmatched
root rows with null values on the right. An inner join removes unmatched rows.

For full outer joins use `join="full"`. Check that your installed Polars version
supports the selected strategy; see [join requirements](pipelines.md#choose-joins-and-output-rows).

## Inspect a failed run

After a processing error, call `hub.get("table_name").table` for inputs or
intermediate tables already registered in that run. Each `execute()` clears
previous results, so these are not a cache of the last successful run.

Use `display(hub)` in a trusted notebook to inspect dependencies and join
settings. The graph shows pipeline structure, not proof that validation or a
step succeeded. See [viewer controls and display requirements](../tutorials/visualization.md).
