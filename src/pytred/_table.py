"""Table definitions shared by execution and inspection of a DataHub class."""

from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import field
import inspect
import sys
from types import MappingProxyType
from typing import Literal
from typing import get_type_hints

from pytred._schema import Schema
from pytred._schema import frame_schema
from pytred._types import InputDefinition
from pytred._types import PolarsJoinMethod
from pytred._types import Root
from pytred.metadata import TableMetadata


if sys.version_info >= (3, 14):
    from annotationlib import Format


@dataclass(frozen=True, slots=True, kw_only=True)
class _TableInfo:
    """A table definition with separate join keys and output uniqueness constraints.

    Each tuple in ``unique_keys`` lists the columns checked by one ``@validate_unique``.
    """

    name: str
    kind: Literal["root", "input", "process"]
    metadata: TableMetadata | None
    schema: Schema | None
    fixed_getter: str | None = None
    declared_order: int | None = None
    order: int = -1
    depends: tuple[str, ...] = ()
    argument_schemas: Mapping[str, Schema] = field(default_factory=lambda: MappingProxyType({}))
    join: PolarsJoinMethod | None = None
    keys: tuple[str, ...] | None = None
    is_optional: bool = False
    unique_keys: tuple[tuple[str, ...], ...] = ()

    @classmethod
    def from_input(
        cls, name: str, definition: InputDefinition, getter: str | None
    ) -> "_TableInfo":
        marker = definition["marker"]
        return cls(
            name=name,
            kind="root" if isinstance(marker, Root) else "input",
            metadata=marker.metadata,
            schema=frame_schema(definition["dtype"]),
            fixed_getter=getter,
        )

    @classmethod
    def from_method(cls, name: str, method: Callable, owner: type, meta: dict) -> "_TableInfo":
        """Build the definition for ``name`` from ``method`` and its decorator settings ``meta``.

        Resolve annotations in the namespace of the declaring class ``owner``.
        """
        # The class name is not bound in the module until __init_subclass__ returns.
        namespace = {**vars(owner), owner.__name__: owner}
        original = inspect.unwrap(method)
        if sys.version_info >= (3, 14):
            signature = inspect.signature(method, annotation_format=Format.FORWARDREF)
            hints = get_type_hints(original, localns=namespace, format=Format.FORWARDREF)
        else:
            signature = inspect.signature(method)
            hints = get_type_hints(original, localns=namespace)
        parameters = tuple(signature.parameters)
        if parameters and parameters[0] in ("self", "cls"):
            parameters = parameters[1:]
        schemas = {arg: model for arg in parameters if (model := frame_schema(hints.get(arg)))}
        return cls(
            name=name,
            kind="process",
            metadata=meta["metadata"],
            schema=frame_schema(hints.get("return")),
            declared_order=meta["table_process_order"],
            depends=parameters,
            argument_schemas=MappingProxyType(schemas),
            join=meta["join"],
            keys=meta["keys"],
            is_optional=meta["is_optional"],
            unique_keys=getattr(method, "__pytred_unique_keys__", ()),
        )
