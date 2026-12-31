from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterator
from collections.abc import Sequence
from dataclasses import replace
from graphlib import CycleError
from graphlib import TopologicalSorter
import inspect
from itertools import pairwise
from logging import getLogger
import sys
from typing import Annotated
from typing import ClassVar
from typing import Literal
from typing import get_args
from typing import get_origin
from typing import get_type_hints
from typing import overload

import polars as pl

from pytred._schema import Schema
from pytred._schema import SchemaValidator
from pytred._schema import frame_schema
from pytred._types import Input
from pytred._types import InputDefinition
from pytred._types import PolarsJoinMethod
from pytred._types import Root
from pytred._types import validate_polars_join
from pytred.data_node import DataNode
from pytred.data_node import EmptyDataNode
from pytred.decorators.polars import call_before_schema_validation
from pytred.decorators.polars import validate_table_keys
from pytred.decorators.polars import validate_unique_keys
from pytred.exceptions import InvalidReturnValueError
from pytred.exceptions import TableNotFoundError
from pytred.helpers import visualize
from pytred.helpers.decorator import get_metadata
from pytred.metadata import TableMetadata


if sys.version_info >= (3, 14):
    from annotationlib import Format


logger = getLogger(__name__)

TableJoinMethod = dict[str, PolarsJoinMethod | None]
TableJoinKeys = dict[str, Sequence[str]]
TableExecutionOrders = dict[str, int]
DeclaredOrders = dict[str, int | None]
PrepareFunctions = dict[str, str]
ValidateFunctions = list[str]


class _Unset:
    pass


_UNSET = _Unset()


class DataHub:
    """Run an ordered pipeline of Polars tables and join its results to a root DataFrame.

    Define a pipeline by subclassing DataHub or an existing hub. Mark one required input
    with ``Annotated[pl.DataFrame, Root(...)]`` to select the base for joins.
    Mark other required inputs with ``Input(...)``. Each processing method receives
    tables by parameter name. Omit the order on any ``@polars_table`` to resolve
    dependencies when defining the class. The class keyword ``metadata``
    describes the final output.

    Use Pandera's Polars ``DataFrame[Model]`` on input fields, table arguments
    and return values. Set ``validate_schemas=True`` in the class header to
    validate prepared inputs, arguments and results. Subclasses inherit the
    setting and may override it. Validation is off by default.

    Use ``@fixed_table("name")`` to load an input on each run or
    ``@fixed_table("name", cache=True)`` to load it once per hub instance.
    Each field can have one getter, including inherited getters.
    Pass the remaining inputs to ``execute()`` on each run.
    A parent pipeline can pass an intermediate DataFrame as the named root of
    a child hub. Raw-input validators run before input preparation. Table
    methods receive the prepared DataFrames.

    Examples
    --------
    >>> from typing import Annotated
    >>> import polars as pl
    >>> from pytred import DataHub
    >>> from pytred._types import Root
    >>> from pytred.decorators import polars_table
    >>> class Scores(DataHub):
    ...     rows: Annotated[pl.DataFrame, Root(metadata=None)]
    ...
    ...     @polars_table(0, "id", join="left")
    ...     def scores(self, rows):
    ...         return rows.select("id", score=pl.col("id") * 10)
    >>> hub = Scores()
    >>> hub.execute(rows=pl.DataFrame({"id": [1, 2]})).rows()
    [(1, 10), (2, 20)]
    """

    table_join_info: TableJoinMethod | None = None
    table_join_keys: TableJoinKeys | None = None
    registered_tables_order: ClassVar[TableExecutionOrders] = {}
    _order_constraints: ClassVar[DeclaredOrders] = {}
    prepare_functions: PrepareFunctions
    validate_functions: ValidateFunctions

    metadata: ClassVar[TableMetadata | None] = None
    validate_schemas: ClassVar[bool] = False
    _schemas: ClassVar[dict[str, dict[str, Schema]]] = {}
    input_tables: ClassVar[dict[str, InputDefinition]] = {}
    _fixed_tables: ClassVar[dict[str, str]] = {}
    _fixed_table_cache: dict[str, pl.DataFrame]
    tables: dict[str, DataNode | EmptyDataNode]
    table_order: TableExecutionOrders

    def __init__(self) -> None:
        self._fixed_table_cache = {}
        self.tables = {}
        self.table_order = self.registered_tables_order.copy()

    def __init_subclass__(
        cls,
        *,
        metadata: TableMetadata | None | _Unset = _UNSET,
        validate_schemas: bool | None = None,
        **kwargs,
    ):
        """Collect this pipeline's input declarations and decorated table methods.

        Raises TypeError for multiple DataHub parents or an invalid fixed table
        target. Raises ValueError for conflicting declarations, multiple roots,
        or multiple getters or prepare hooks targeting the same input.
        """
        super().__init_subclass__(**kwargs)
        (
            table_join_info,
            table_join_keys,
            declared_orders,
            cls.prepare_functions,
            cls.validate_functions,
            cls._fixed_tables,
        ) = DataHub._get_decorators(cls)

        reserved = vars(DataHub).keys() | DataHub.__annotations__.keys()
        if conflicts := reserved.intersection(cls._fixed_tables.values()):
            raise ValueError(f"Fixed getters conflict with DataHub members: {sorted(conflicts)}")

        parent = cls._validate_table_inheritance()
        if not isinstance(metadata, _Unset):
            cls.metadata = metadata
        if validate_schemas is not None:
            cls.validate_schemas = validate_schemas

        cls.input_tables = cls._collect_inputs()

        if conflicts := cls.input_tables.keys() & declared_orders.keys():
            raise ValueError(f"Input tables conflict with processing methods: {sorted(conflicts)}")

        cls.table_join_info = table_join_info
        cls.table_join_keys = table_join_keys
        cls._schemas = {}
        for name, definition in cls.input_tables.items():
            schema = frame_schema(definition["dtype"])
            cls._schemas[name] = {"return": schema} if schema is not None else {}
        for name in declared_orders:
            owner = next(base for base in cls.__mro__ if name in vars(base))
            # The class name is not bound in the module until __init_subclass__ returns.
            namespace = {**vars(owner), owner.__name__: owner}
            method = inspect.unwrap(getattr(cls, name))
            if sys.version_info >= (3, 14):
                hints = get_type_hints(method, localns=namespace, format=Format.FORWARDREF)
            else:
                hints = get_type_hints(method, localns=namespace)
            cls._schemas[name] = {
                arg: model for arg, hint in hints.items() if (model := frame_schema(hint))
            }

        # Inherit explicit numbers, never the positions assigned by automatic ordering.
        orders = parent._order_constraints.copy()
        offset = max((n for n in orders.values() if n is not None), default=-1) + 1
        for name, order in declared_orders.items():
            if name not in orders:
                orders[name] = None if order is None else offset + order
        cls._order_constraints = orders
        cls.registered_tables_order = cls._resolve_table_order(orders)

    @classmethod
    def get_schema(cls, table_name: str, *, argument: str | None = None) -> Schema | None:
        """Look up the Pandera model on an input field or a table's return value.

        Pass ``argument`` to inspect a parameter of the named table method instead.
        Returns None for an untyped boundary and raises KeyError for an unknown
        table. No hub instance, input data or validation is needed.
        """
        return cls._schemas[table_name].get(argument if argument is not None else "return")

    @classmethod
    def _table_arguments(cls, name: str) -> list[str]:
        method = getattr(cls, name)
        if sys.version_info >= (3, 14):
            signature = inspect.signature(method, annotation_format=Format.FORWARDREF)
        else:
            signature = inspect.signature(method)
        names = list(signature.parameters)
        if names and names[0] in ("self", "cls"):
            return names[1:]
        return names

    @classmethod
    def _resolve_table_order(cls, orders: DeclaredOrders) -> TableExecutionOrders:
        """Return execution positions from the per-table numbers in ``orders``.

        Preserve explicit numbers unless one is missing. In that case, resolve
        dependencies and raise ValueError on cycles.
        """
        numbered = {name: order for name, order in orders.items() if order is not None}
        if len(numbered) == len(orders):
            return numbered

        sorter: TopologicalSorter[str] = TopologicalSorter(dict.fromkeys(orders, ()))
        for name in orders:
            sorter.add(name, *(arg for arg in cls._table_arguments(name) if arg in orders))

        groups: defaultdict[int, list[str]] = defaultdict(list)
        for name, order in numbered.items():
            groups[order].append(name)
        for earlier, later in pairwise(sorted(groups)):
            for name in groups[later]:
                sorter.add(name, *groups[earlier])

        try:
            return {name: index for index, name in enumerate(sorter.static_order())}
        except CycleError as error:
            path = " -> ".join(error.args[1])
            raise ValueError(
                f"{cls.__name__} has a cycle in dependencies or order: {path}"
            ) from error

    @classmethod
    def _collect_inputs(cls) -> dict[str, InputDefinition]:
        """Resolve local and inherited input fields and check fixed table targets.

        The field annotation defines the input's role and metadata. Every fixed
        table getter must target a declared Polars DataFrame field.
        """
        hints = get_type_hints(cls, include_extras=True)
        definitions: dict[str, InputDefinition] = {}
        for name, annotation in hints.items():
            if get_origin(annotation) is not Annotated:
                continue
            dtype, *extras = get_args(annotation)
            markers = [extra for extra in extras if isinstance(extra, Input)]
            if len(markers) > 1:
                raise ValueError(
                    f"{cls.__name__}.{name} has multiple input markers. "
                    "Use a single Input or Root marker."
                )
            if markers:
                definitions[name] = {"dtype": dtype, "marker": markers[0]}

        for name, getter in cls._fixed_tables.items():
            dtype = definitions[name]["dtype"] if name in definitions else None
            if dtype is not pl.DataFrame and frame_schema(dtype) is None:
                raise TypeError(
                    f"{cls.__name__}.{getter} targets {name!r}. "
                    f"Declare {name} as Annotated[pl.DataFrame, Root(...)] "
                    "or Annotated[pl.DataFrame, Input(...)]."
                )
        roots = [name for name, item in definitions.items() if isinstance(item["marker"], Root)]
        if len(roots) > 1:
            raise ValueError(f"{cls.__name__} can have only one Root. Found {roots}.")
        return definitions

    @classmethod
    def _validate_table_inheritance(cls) -> type[DataHub]:
        """Find the single hub parent and reject overrides of its pipeline methods."""
        parents = [base for base in cls.__bases__ if issubclass(base, DataHub)]
        if len(parents) != 1:
            raise TypeError(f"{cls.__name__} must have a single DataHub parent.")
        parent = parents[0]
        inherited_methods = (
            *parent.registered_tables_order,
            *parent._fixed_tables.values(),
            *getattr(parent, "validate_functions", ()),
            *getattr(parent, "prepare_functions", {}).values(),
        )
        for name in inherited_methods:
            if name in cls.__dict__ or inspect.getattr_static(
                cls, name
            ) is not inspect.getattr_static(parent, name):
                raise ValueError(f"{cls.__name__} redefines inherited pipeline method {name!r}.")
        return parent

    @property
    def root_df(self):
        """Return the root DataFrame registered in the current run.

        Raises KeyError if the declared root has not yet been supplied, or
        RuntimeError if the hub has no root declaration or the root was skipped.
        """
        name = self.get_root_table_name()
        node = self.get(name)
        if isinstance(node, DataNode):
            return node.table
        raise RuntimeError(f"Root table {name!r} was skipped.")

    def validate_tables_is_node(self, *tables) -> list[DataNode]:
        """Return positional DataNodes in order, preserving their join settings.

        Raises TypeError for a non-node argument or ValueError for an unsupported
        join or a node named after the root.
        """
        input_data_node = []
        for data_node in tables:
            if isinstance(data_node, DataNode):
                validate_polars_join(data_node.join)
                input_data_node.append(data_node)
            else:
                raise TypeError(f"tables must be DataNode, not {type(data_node)}.")

        for node in input_data_node:
            if node.name == self.get_root_table_name():
                raise ValueError(f"Cannot pass the root table '{node.name}' as a DataNode.")
        return input_data_node

    @staticmethod
    def parse_tables_to_node(**tables) -> list[DataNode]:
        """
        Wrap named DataFrames as DataNodes.
        """
        input_tables: list[DataNode] = []
        for name, df in tables.items():
            if isinstance(df, pl.DataFrame):
                input_tables.append(DataNode(df, keys=None, join=None, name=name))
            else:
                raise TypeError(f"named_tables must be pl.DataFrame, not {type(df)}.")
        return input_tables

    @staticmethod
    def sort_tables_by_execute_order(table_order: dict[str, int]) -> list[tuple[str, int]]:
        """
        convert dictionary to list
        """

        list_table_order = sorted(table_order.items(), key=lambda x: x[1])

        return list_table_order

    @staticmethod
    def _get_decorators(
        hub: type[DataHub],
    ) -> tuple[
        TableJoinMethod,
        TableJoinKeys,
        DeclaredOrders,
        PrepareFunctions,
        ValidateFunctions,
        dict[str, str],
    ]:
        """Collect processing steps, input hooks and fixed table methods."""
        table_join_info = {}
        table_join_keys = {}
        table_order = {}
        prepare_input_fn: PrepareFunctions = {}
        validate_input_fn_list = []
        fixed_tables: dict[str, str] = {}

        for function_name, function in inspect.getmembers(hub):
            pytred_meta = getattr(function, "__pytred_meta__", None)
            if pytred_meta is None:
                continue

            if pytred_meta["meta_type"] == "table":
                table_join_info[function_name] = pytred_meta["join"]
                table_order[function_name] = pytred_meta["table_process_order"]
                if keys := pytred_meta.get("keys", None):
                    table_join_keys[function_name] = keys

            elif pytred_meta["meta_type"] == "fixed":
                target = pytred_meta["target"]
                if target in fixed_tables:
                    raise ValueError(
                        f"{hub.__name__} defines two fixed tables for {target!r}: "
                        f"{fixed_tables[target]} and {function_name}."
                    )
                fixed_tables[target] = function_name

            elif pytred_meta["meta_type"] == "prepare":
                target = pytred_meta["target"]
                if target in prepare_input_fn:
                    previous = prepare_input_fn[target]
                    raise ValueError(
                        f"{hub.__name__} defines two prepare hooks for {target!r}: "
                        f"{previous} and {function_name}. Combine them into one method."
                    )
                prepare_input_fn[target] = function_name

            elif pytred_meta["meta_type"] == "validate":
                validate_input_fn_list.append(function_name)

        return (
            table_join_info,
            table_join_keys,
            table_order,
            prepare_input_fn,
            validate_input_fn_list,
            fixed_tables,
        )

    def get_root_table_name(self) -> str:
        """Return the declared root field name, raising RuntimeError if none is declared."""
        root_name = None
        for name, defs in self.input_tables.items():
            if isinstance(defs["marker"], Root):
                root_name = name

        if root_name is None:
            raise RuntimeError("Root table is not found.")
        else:
            return root_name

    def get_input_table_names(self) -> list[str]:
        """Return all declared input names, including the root.

        These names are available before execution. Raises RuntimeError when
        the pipeline declares no inputs.
        """
        inputs = []
        for name, defs in self.input_tables.items():
            if isinstance(defs["marker"], Input):
                inputs.append(name)

        if inputs:
            return inputs
        else:
            raise RuntimeError("Input table is not found.")

    def __call__(
        self,
        *tables: DataNode,
        filter: pl.Expr | None = None,
        **named_tables: pl.DataFrame,
    ) -> pl.DataFrame:
        """
        Execute the pipeline with the same inputs and filter as execute().
        """
        return self.execute(*tables, filter=filter, **named_tables)

    def execute(
        self,
        *tables: DataNode,
        filter: pl.Expr | None = None,
        **named_tables: pl.DataFrame,
    ) -> pl.DataFrame:
        """
        Clear previous results, register inputs, execute methods and join their outputs.

        Parameters
        ----------
        *tables : DataNode
            Computed non-root tables, each with its own name and join settings.
        filter : pl.Expr, optional
            Filter applied after all joins and post_step().
        **named_tables : pl.DataFrame
            Supply each input that has no fixed table, passing the root by keyword.
            Additional named DataFrames can supply dependencies.

        Returns
        -------
        pl.DataFrame
            The root joined with the selected tables, after post_step() and
            the optional filter.

        Raises
        ------
        TypeError
            A positional input is not a DataNode or a named input is not a DataFrame.
        ValueError
            A declared input is missing, an input name is supplied more than
            once (including a fixed table), or a positional DataNode has the root's name.
        InvalidReturnValueError
            A fixed table getter did not return a Polars DataFrame.
        TableNotFoundError
            A required processing method depends on unregistered or skipped tables.
        SchemaValidationError
            Pandera rejected a prepared input, a method argument or a return value.

        Notes
        -----
        Each call clears previous results and registers all inputs, including
        fixed tables. Cached getters retain the raw frame across runs. Raw
        validators run on every batch, then prepare hooks read the inputs.
        Their replacements are applied together before the table methods run.
        If validation or preparation fails, the run stops and `get()` still
        exposes the registered inputs. If a table method fails, `get()` also
        exposes completed intermediate tables.
        """
        # initialize
        self.tables = {}
        self.table_order = {}

        input_tables = self.validate_tables_is_node(*tables)
        input_tables.extend(self.parse_tables_to_node(**named_tables))
        provided_names = {node.name for node in input_tables}
        if conflicts := provided_names & self._fixed_tables.keys():
            names = ", ".join(sorted(conflicts))
            raise ValueError(f"Cannot supply fixed tables to execute(): {names}")
        missing_names = self.input_tables.keys() - provided_names - self._fixed_tables.keys()
        if missing_names:
            names = ", ".join(sorted(missing_names))
            raise ValueError(f"Missing required input tables: {names}")

        if self._fixed_tables:
            fixed = {name: getattr(self, getter)() for name, getter in self._fixed_tables.items()}
            input_tables.extend(self.parse_tables_to_node(**fixed))

        # User defined tables
        self.table_order.update(self.registered_tables_order)

        # input tables
        for data_node in input_tables:
            if data_node.name in self.tables.keys():
                raise ValueError(f"{data_node.name} is duplicated.")

            self.tables[data_node.name] = data_node
            self.table_order[data_node.name] = -1

        # Check table
        if len(self.table_order) == 0:
            raise TableNotFoundError(f"There are no table in {self.__class__.__name__}.")

        self.validate_raw_tables()
        self.prepare_tables()

        if self.validate_schemas or max(self.table_order.values()) >= 0:
            self.create_tables()

        # join table
        df = self.steps()

        # processing of joined dataframe
        df = self.post_step(df)

        # filter
        if filter is not None:
            df = df.filter(filter)

        return df

    def _hook_input_node(self, method_name: str, name: str) -> DataNode:
        try:
            node = self.tables[name]
        except KeyError as err:
            raise KeyError(
                f"{type(self).__name__}.{method_name} requires input table {name!r}. "
                "Supply it when calling execute()."
            ) from err
        if not isinstance(node, DataNode):
            raise TypeError(
                f"{type(self).__name__}.{method_name} requires a DataFrame for {name!r}. "
                "The table was skipped."
            )
        return node

    def validate_raw_tables(self):
        """Run validators on the registered inputs. A validator exception stops execution."""
        for method_name in self.validate_functions:
            method = getattr(self, method_name)
            input_names = inspect.signature(method).parameters
            inputs = {name: self._hook_input_node(method_name, name).table for name in input_names}
            method(**inputs)

    def prepare_tables(self):
        """Prepare replacements from raw inputs and register them once all hooks succeed.

        Raises InvalidReturnValueError if a hook returns anything other than
        a Polars DataFrame. Registered inputs retain their raw tables on failure.
        """
        prepared_nodes = {}
        for table_name, method_name in self.prepare_functions.items():
            data_node = self._hook_input_node(method_name, table_name)
            method = getattr(self, method_name)
            input_names = inspect.signature(method).parameters
            inputs = {name: self._hook_input_node(method_name, name).table for name in input_names}
            prepared = method(**inputs)
            if not isinstance(prepared, pl.DataFrame):
                raise InvalidReturnValueError(
                    f"{type(self).__name__}.{method_name} must return a polars.DataFrame "
                    f"for input {table_name!r}, got {type(prepared).__name__}."
                )
            prepared_nodes[table_name] = replace(data_node, table=prepared)

        self.tables.update(prepared_nodes)

    def steps(self) -> pl.DataFrame:
        """
        Joins root_df and each tables according to the specified join conditions.

        Returns
        -------
        pl.DataFrame
            The DataFrame after joining the specified tables.
        """
        if self.table_order is None:
            raise RuntimeError("Unexpected Error: table_order is None.")
        df = self.root_df.clone()

        for name, _ in sorted(self.table_order.items(), key=lambda x: x[1]):
            table_node = self.tables[name]
            if table_node.join is None or isinstance(table_node, EmptyDataNode):
                # This is used only preprocessing.
                continue
            df = df.join(
                table_node.table,
                on=table_node.keys,
                how=table_node.join,
                suffix=f"_{table_node.name}",
            )
        return df

    @classmethod
    def collect_table_and_arguments(
        cls, table_order: dict[str, int], include_input_table: bool = False
    ) -> Iterator[tuple[int, str, list[str]]]:
        list_table_order = cls.sort_tables_by_execute_order(table_order)

        for name, order in list_table_order:
            if order == -1 and not include_input_table:
                continue

            yield order, name, cls._table_arguments(name) if order >= 0 else []

    def _validate_inputs(self, validator: SchemaValidator) -> None:
        validated = {}
        for name in self.input_tables:
            schema = self.get_schema(name)
            if schema is not None:
                node = self.get(name, allow_skipped=False)
                table = validator.validate(
                    node.table, schema, f"{type(self).__name__} input {name!r}"
                )
                validated[name] = replace(node, table=table)
        self.tables.update(validated)

    def _run_table(
        self, name: str, arguments: list[str], validator: SchemaValidator | None
    ) -> pl.DataFrame:
        """Call ``name`` with tables in ``arguments`` order and return its checked output.

        When supplied, ``validator`` applies Pandera schemas to arguments and the result.
        """
        method = getattr(self, name)
        inputs = []
        location = f"{type(self).__name__}.{name}"
        for argument in arguments:
            frame = self.get(argument, allow_skipped=False).table
            if validator and (schema := self.get_schema(name, argument=argument)):
                frame = validator.validate(frame, schema, f"{location} argument {argument!r}")
            inputs.append(frame)

        if not validator or not (schema := self.get_schema(name)):
            return method(*inputs)

        raw = call_before_schema_validation(method, inputs)
        result = validator.validate(raw, schema, f"{location} return value")
        if keys := get_metadata(method, "keys"):
            validate_table_keys(result, keys, name)
        for unique_keys in getattr(method, "__pytred_unique_keys__", ()):
            validate_unique_keys(result, unique_keys, name)
        return result

    def create_tables(self):
        """
        Creates tables based on the annotated functions and their execution order.

        Raises TableNotFoundError with the method name and all unavailable
        dependencies when a required method cannot run.
        """
        validator = SchemaValidator() if self.validate_schemas else None
        if validator:
            self._validate_inputs(validator)
        for _, name, arg_table_names in self.collect_table_and_arguments(self.table_order):
            # data processing function
            process_fn = getattr(self, name)

            # Collect argument tables that do not exist
            missing_tables = [
                t
                for t in arg_table_names
                if t not in self.tables or isinstance(self.tables[t], EmptyDataNode)
            ]
            if missing_tables:
                if get_metadata(process_fn, "is_optional"):
                    logger.debug(
                        f"Process '{name}' is skipped, because these tables are not found: "
                        f"{missing_tables}"
                    )
                    self.tables[name] = EmptyDataNode(
                        name=name,
                        join=self.table_join_info[name],
                        keys=self.table_join_keys.get(name),
                        is_optional=True,
                        metadata=get_metadata(process_fn, "metadata"),
                    )
                else:
                    details = [
                        (
                            f"{table_name} (not registered)"
                            if table_name not in self.tables
                            else f"{table_name} (skipped)"
                        )
                        for table_name in missing_tables
                    ]
                    raise TableNotFoundError(
                        f"{type(self).__name__}.{name} cannot run because required tables "
                        f"are unavailable: {', '.join(details)}."
                    )
            else:
                table = self._run_table(name, arg_table_names, validator)
                self.tables[name] = DataNode(
                    table,
                    self.table_join_keys.get(name),
                    join=self.table_join_info[name],
                    name=name,
                    metadata=get_metadata(process_fn, "metadata"),
                )

        # Validate to self.tables is not empty.
        if self.tables is None or len(self.tables) == 0:
            raise RuntimeError("There are not tables.")

    def post_step(self, df: pl.DataFrame) -> pl.DataFrame:
        """
        Transform the joined DataFrame before the final execute() filter.

        Override this method to add final processing. The default implementation
        returns the DataFrame unchanged.

        Parameters
        ----------
        df : pl.DataFrame
            The DataFrame to be processed.

        Returns
        -------
        pl.DataFrame
            The processed DataFrame.
        """
        return df

    @overload
    def get(self, table_name: str, *, allow_skipped: Literal[False]) -> DataNode: ...

    @overload
    def get(
        self, table_name: str, *, allow_skipped: Literal[True] = True
    ) -> DataNode | EmptyDataNode: ...

    @overload
    def get(self, table_name: str, *, allow_skipped: bool) -> DataNode | EmptyDataNode: ...

    def get(self, table_name: str, *, allow_skipped: bool = True) -> DataNode | EmptyDataNode:
        """Look up an input or intermediate table from the current run by name.

        Parameters
        ----------
        table_name : str
            Input name or decorated processing method name.
        allow_skipped : bool, default True
            Return a placeholder for a skipped step. Set False to require a DataNode.

        Returns
        -------
        DataNode or EmptyDataNode
            Registered table, or a placeholder for a skipped optional step.

        Raises
        ------
        KeyError
            The name is not registered in this run, including before the first
            execution.
        TableNotFoundError
            The table was skipped and allow_skipped is False.
        """
        try:
            node = self.tables[table_name]
        except KeyError as err:
            raise KeyError(
                f"table '{table_name}' is not found: Current table list {self.tables.keys()}."
            ) from err
        if not allow_skipped and isinstance(node, EmptyDataNode):
            raise TableNotFoundError(f"table '{table_name}' was skipped.")
        return node

    def _repr_html_(self):
        """Display a self-contained graph snapshot without running the pipeline."""
        return visualize.render_datahub_html(self)
