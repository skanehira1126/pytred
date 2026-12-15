# Input declarations

Import `Root` and `Input` from `pytred._types`. Declare exactly one root across
the fields and [fixed table getters](../guides/pipelines.md#use-a-fixed-table)
of a `DataHub` subclass. Pass the fields on each call to `execute()`. Fixed
tables supply their own inputs and cannot also be declared as fields.
Input names must differ from decorated processing method names. Fixed table
getters must also avoid `DataHub` attributes such as `root_df`. A collision
raises `ValueError` when the class is defined.

```python
from typing import Annotated

import polars as pl

from pytred import DataHub
from pytred._types import Input, Root


class Orders(DataHub):
    customers: Annotated[pl.DataFrame, Root(metadata=None)]
    orders: Annotated[pl.DataFrame, Input(metadata=None)]


hub = Orders()
result = hub.execute(
    customers=pl.DataFrame({"id": [1, 2]}),
    orders=pl.DataFrame({"id": [1], "amount": [10]}),
)
```

The root supplies the starting rows and columns of the output. Named input
DataFrames are available to processing methods by name; they are not joined
automatically. In this example, the output is the `customers` table.

`metadata` is required on both markers. Pass `None` when no description is
needed, or a [TableMetadata](metadata.md) instance. Metadata describes the input;
it does not validate DataFrame contents. Use `validate_raw_inputs` for runtime
checks and `prepare_input` for input transformations; see [decorators](decorators.md).

A positional `DataNode` can supply a declared non-root input while retaining
its own metadata and join settings. Supply a root declared as a field by keyword.
Undeclared named DataFrames can also be supplied as dependencies. Leave a name
undeclared if it should be absent on some runs; `Input` always makes it required,
even when only an optional processing method uses it.

::: pytred._types.Root
    options:
      members: false

::: pytred._types.Input
    options:
      members: false
