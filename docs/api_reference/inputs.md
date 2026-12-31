# Input declarations

Import `Root` and `Input` from `pytred._types` and use them in `Annotated` fields
on a subclass of `DataHub`. Declare exactly one root. Supply each field on every
call to `execute()` unless a [fixed table getter](../guides/pipelines.md#use-a-fixed-table)
provides it. Input names must differ from decorated processing method names.

Each field can have one fixed table getter, including inherited getters.
Two distinct methods targeting the same field raise `ValueError` at class
definition. Getter names must not shadow `DataHub` members such as `root_df`.
If a class body defines a method twice under the same name, Python keeps
only its last definition.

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
To describe and validate the prepared columns, use a
[Pandera model](../guides/schemas.md) inside `Annotated`.

A positional `DataNode` can supply a declared non-root input while retaining
its own metadata and join settings. Supply a non-fixed root by keyword.
Undeclared named DataFrames can also be supplied as dependencies. Leave a name
undeclared if it should be absent on some runs; `Input` always makes it required,
even when only an optional processing method uses it.

::: pytred._types.Root
    options:
      members: false

::: pytred._types.Input
    options:
      members: false
