import ast
import inspect
from pathlib import Path
from textwrap import dedent
from typing import cast

from pytred.data_hub import DataHub


def _source_location(obj) -> dict | None:
    obj = inspect.unwrap(obj)
    try:
        filename = inspect.getsourcefile(obj)
        if filename is None or not Path(filename).is_file():
            return None
        _, line = inspect.getsourcelines(obj)
    except (OSError, TypeError):
        return None
    return {"file": str(Path(filename).resolve()), "line": line}


def _input_source_locations(hub_class: type[DataHub], source: dict | None) -> dict:
    if source is None:
        return {}
    lines, start = inspect.getsourcelines(hub_class)
    try:
        definition = cast(ast.ClassDef, ast.parse(dedent("".join(lines))).body[0])
    except SyntaxError:
        return {}
    return {
        node.target.id: {"file": source["file"], "line": start + node.lineno - 1}
        for node in definition.body
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)
    }


def get_datahub_metadata(hub_class: type[DataHub]) -> dict:
    """Return metadata and source locations without constructing or running the hub.

    Source locations contain an absolute file path and a one-based starting line
    (including decorators), or None when no source file can be inspected. Input
    locations point to annotations in the declaring class; inferred inputs
    have no declaration and therefore no source location.
    """
    if not isinstance(hub_class, type) or not issubclass(hub_class, DataHub):
        raise TypeError("The target must be a DataHub subclass")

    datahub_name = f"{hub_class.__module__}:{hub_class.__qualname__}"
    hub_source = _source_location(hub_class)
    input_sources = {}
    remaining = set(hub_class.input_tables)
    for owner in hub_class.__mro__:
        declared = remaining.intersection(inspect.get_annotations(owner))
        if declared:
            owner_source = hub_source if owner is hub_class else _source_location(owner)
            locations = _input_source_locations(owner, owner_source)
            input_sources.update({name: locations.get(name) for name in declared})
            remaining.difference_update(declared)

    # Of output table from DataHub
    metadata_datahub: dict[str, object]
    if hub_class.metadata is None:
        metadata_datahub = {
            "name": datahub_name,
            "metadata_status": "unset",
            "metadata": None,
        }
    else:
        metadata_datahub = {
            "name": datahub_name,
            "metadata_status": "defined",
            "metadata": hub_class.metadata.model_dump(mode="json"),
        }
    metadata_datahub["source"] = hub_source

    tables: list[dict] = []
    seen = set(hub_class._table_info)
    for name, info in hub_class._table_info.items():
        generated = info.kind == "process"
        metadata = info.metadata
        tables.append(
            {
                "order": info.order,
                "name": name,
                "depends": list(info.depends),
                "is_optional": info.is_optional if generated else None,
                "metadata_status": "defined" if metadata is not None else "unset",
                "metadata": metadata.model_dump(mode="json") if metadata is not None else None,
                "source": (
                    _source_location(getattr(hub_class, name))
                    if generated
                    else input_sources.get(name)
                ),
            }
        )
        for source in info.depends:
            if source not in seen:
                tables.append(
                    {
                        "order": -1,
                        "name": source,
                        "depends": [],
                        "is_optional": None,
                        "metadata_status": "unset",
                        "metadata": None,
                        "source": None,
                    }
                )
                seen.add(source)

    output_metadata = {
        "DataHub": metadata_datahub,
        "tables": sorted(tables, key=lambda x: (x["order"], x["name"])),
    }

    return output_metadata
