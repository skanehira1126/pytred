# pytred
Python Tools for Refinement and Enhancement of Data

Define a Polars pipeline as a subclass of `DataHub`. Each decorated method
produces a table. Method arguments name its dependencies, and the decorator
specifies how to join its output to the root table. With pytred 1.3.0+,
[omit the order on any step](docs/guides/pipelines.md#resolve-execution-order)
to compute the execution order from dependencies and the remaining numbers.
Use [Pandera's `DataFrame[Model]`](docs/guides/schemas.md) to validate individual
inputs, arguments and return values automatically. Use `pl.DataFrame` to skip Pandera.
Define models at module scope before the hub so `@polars_table` can resolve
the annotations when it decorates each method.

## Quick start

This guide targets pytred 1.x (Python 3.11–3.14). Install the latest stable release
in your project's Python environment:

```bash
python -m pip install --upgrade "https://github.com/skanehira1126/pytred/archive/refs/tags/latest.zip"
```

The `latest` tag tracks the latest stable Python package release. pip builds the
package from its source archive; Git is not required. For reproducible environments,
replace `latest` in the URL with a version tag, such as `1.0.1`.

For development, run `pip install -e .` from the repository root.

```python
from typing import Annotated

import polars as pl

from pytred import DataHub
from pytred._types import Input, Root
from pytred.decorators import polars_table
from pytred.metadata import TableMetadata


class CustomerTotals(DataHub):
    customers: Annotated[pl.DataFrame, Root(metadata=None)]
    orders: Annotated[pl.DataFrame, Input(metadata=TableMetadata(description="Order amounts"))]

    @polars_table(0, "id", join="left")
    def totals(self, orders):
        return orders.group_by("id").agg(total=pl.col("amount").sum())


hub = CustomerTotals()
result = hub.execute(
    customers=pl.DataFrame({"id": [1, 2]}),
    orders=pl.DataFrame({"id": [1, 1], "amount": [10, 20]}),
)
# result has columns id, total and rows (1, 30), (2, null).
```

Choose one `Root` as the starting table for joins. Pass the root by keyword
and supply the other inputs on each run, omitting fixed tables. Additional
named DataFrames are available to methods by name. Pass a positional
`DataNode` to `execute()` to supply a computed, non-root table with its own
name, join method and keys.

With pytred 1.2.0+, the hub can load `customers`. Keep its declaration and add a
[fixed table](docs/guides/pipelines.md#use-a-fixed-table) getter.
Use `@fixed_table("customers")` to reload on each run or
`@fixed_table("customers", cache=True)` to reuse the raw DataFrame within
one hub instance. The decorator works with both `Root` and `Input` fields.

For a full outer join, use `join="full"` with a decorator or a `DataNode`.
Migrate existing `join="outer"` declarations to `join="full"`. pytred 1.3.0+
installs Polars 1.20+ and Pandera 0.34+ with its Polars integration.

**Upgrading to 1.3.0** — Table decorators now allow repeated join keys.
Remove `is_validate_unique`. To keep checking uniqueness, add
[`@validate_unique("id")`](docs/guides/pipelines.md#check-output-uniqueness)
above the table decorator for the converted result or below it for the
method's original output.

Each call clears the previous run's tables. After execution,
`hub.get("totals").table` returns the intermediate result. After a processing
error, `get()` can inspect tables already registered in that run. To compose
pipelines, pass a parent step's DataFrame to a child hub's `execute()` as its
named root.

For an optional step in pytred 1.2.0+, use `hub.get("totals", allow_skipped=False)`
to require a computed result. A skipped step raises `TableNotFoundError`.
A result with zero rows still returns a `DataNode`.

## Examples

1. [basic preprocessing](https://github.com/skanehira1126/pytred/blob/main/examples/01_basic_preprocessing.ipynb)
1. [Preprocessing with completed data](https://github.com/skanehira1126/pytred/blob/main/examples/02_use_completed_data.ipynb)
1. [visualize workflow](https://github.com/skanehira1126/pytred/blob/main/examples/03_visualize_workflow.ipynb)

## Notebook visualization

Use `display(hub)` in a notebook with trusted HTML, JavaScript and sandboxed iframe support to explore the
pipeline interactively. Zoom, pan, select a node to inspect dependencies and join
conditions, or switch the layout direction. Rendering does not execute the pipeline.
Cytoscape.js and Dagre are bundled with the package; no CDN or Node.js is required.
See the [visualization guide](https://github.com/skanehira1126/pytred/blob/main/docs/tutorials/visualization.md).

## Metadata inspection

Python 3.11 through 3.14 is supported. Define table and column metadata with
`pytred.metadata.TableMetadata` and `ColumnMetadata`. Pass table metadata to
`@polars_table(..., metadata=...)` or declare output metadata on a DataHub subclass
with `class MyDataHub(DataHub, metadata=...):`.

Inspect an importable DataHub class from the command line:

```bash
pytred --version
pytred metadata my_project.pipeline:MyDataHub
```

With pytred 1.1+, use `--compact` for a short text outline or `--table NAME` to
select one input or generated table (the options can be combined):

```bash
pytred metadata my_project.pipeline:MyDataHub --compact
pytred metadata my_project.pipeline:MyDataHub --table totals
```

Compact output includes execution order, dependencies, optional flags and
`FILE:LINE` source locations, without detailed metadata or method bodies.
Selecting a table retains the hub entry and dependency names; it does not add
the dependencies' entries. An unknown table is a usage error (exit code 2).

The same information is available as a JSON-compatible dictionary in Python:

```python
from pytred.helpers.metadata import get_datahub_metadata
from my_project.pipeline import MyDataHub

metadata = get_datahub_metadata(MyDataHub)
```

Inspection does not construct the DataHub or execute its processing methods.
The CLI imports the target module, so its top-level code runs normally.
The result contains `DataHub` and `tables`. Each entry has `metadata_status`:
`defined` for configured metadata or `unset` for missing metadata. The `metadata`
field is an object when defined and `null` otherwise in JSON.

Starting in 1.1, each entry also has `source`: an absolute `file` path and a
one-based `line` at the beginning of the definition, including decorators.
Declared inputs point to annotations directly in the class body. Inferred
inputs and definitions without retrievable source files have `source: null`
(`source unavailable` in compact output).

Each table entry also includes `is_optional`: `true` or `false` for processing
methods, and `null` for input tables where it does not apply. This describes
whether a method can be skipped when dependencies are missing, not whether it
was skipped during an execution.

Input definitions come from the class annotations shown in the quick start.
Set `metadata=None` when a table has no description. The CLI reads declared
metadata without inspecting DataFrame contents. A supplied DataNode keeps its
own metadata, so its runtime metadata may differ from the pipeline declaration.

## Codex plugin

The Codex plugin helps you build pipelines with `DataHub` and `DataNode`,
reuse fixed inputs across batches, diagnose skipped steps, and inspect
workflows in a notebook.

The plugin's guide targets pytred 1.x. Install the Python package as shown in
Quick start, then install the Codex plugin separately from the repository marketplace:

```bash
codex plugin marketplace add skanehira1126/pytred
codex plugin add pytred@pytred
```

To use a local checkout as the marketplace source, run from the repository root:

```bash
codex plugin marketplace add .
codex plugin add pytred@pytred
```

These commands register the marketplace and plugin in your Codex environment;
running them inside a repository does not limit the installation to that repository.
For use only in a particular repository, place the `pytred-usage` skill folder under
that repository's `.agents/skills/` instead.

Start a new Codex task after installation and select `pytred-usage`, or ask for help
with a pytred pipeline. The plugin includes its own usage guide and does not require
a pytred source checkout. It does not install Python dependencies; `pip install`
does not register the Codex plugin.

The plugin lives in `plugins/pytred`, with its own version in
`plugins/pytred/.codex-plugin/plugin.json`. The repository marketplace is defined in
`.agents/plugins/marketplace.json`. Repository skill links in `.agents/skills` and
`.codex/skills` point to the same plugin skill, so edit only
`plugins/pytred/skills/pytred-usage`. If you previously installed the standalone
skill into your user skill directory, remove that old copy when switching to the
plugin to avoid duplicate skills.
