---
name: pytred-usage
description: Build, explain, or debug pytred pipelines with DataHub, DataNode, @polars_table, and @fixed_table. Covers input hooks, skipped steps, metadata definition and inspection, the pytred CLI, and notebook visualization. Excludes generic Polars work without pytred and Codex plugin installation.
---

# Pytred Usage

Help the user obtain the intended output table or understand a specific pytred behavior. The user's explicit requirements take precedence over this skill's recommendations. Adapt the examples to their table names, keys, and expected output.

## Choose the relevant guidance

Read only the relevant guidance below. Section names refer to the bundled [usage guide](references/usage-guide.md); resolve paths relative to this skill, including when installed in another project.

| Request | Sections to read |
| --- | --- |
| Build or modify preprocessing | Core Model; Build a Reusable Pipeline Class |
| Extend an existing hub with additional tables | Core Model; Define Table Metadata |
| Configure table decorators, optional steps, or key validation | [Decorators: Table methods](references/decorators.md#table-methods) |
| Load a root or lookup table in the hub, or reuse it across runs | [Fixed tables](references/decorators.md#fixed-tables) |
| Validate or prepare raw inputs | [Decorators: Validate and prepare inputs](references/decorators.md#validate-and-prepare-inputs) |
| Type tables or validate with Pandera | [Pandera schemas](references/usage-guide.md#pandera-schemas) |
| Join already computed tables | Core Model; Compose Existing Tables with DataNode |
| Explain missing columns, skipped steps, or errors from `DataHub.get()` | Core Model and [Inspect and Debug](references/usage-guide.md#inspect-and-debug) |
| Explain post_step or output filters | Core Model |
| Inspect a notebook workflow | Notebook Visualization |
| Define input, intermediate, or output metadata | Define Table Metadata |
| Inspect metadata or use the pytred CLI | [CLI guide](references/cli-guide.md) |

Identify the root, required inputs and output join keys before writing a pipeline. Keep the scope of the answer tied to the request; a usage explanation does not require creating a notebook.

## Use the right evidence

- For a usage question, start with the guide and the user's code. The plugin supplies instructions, not the Python package or the pytred source repository.
- This guide targets pytred 1.x, with `Root` and `Input` in `pytred._types`. Before executing a pipeline or CLI command, check the installed version in the project's Python environment. For another version, inspect its API before adapting these examples.
- The guide's Source Map lists optional checkout references. Do not assume those files exist in the user's project, or require a checkout to use the bundled guide.
- Infer input schemas and join keys from supplied code or data. If a missing choice would change the resulting rows or columns, ask a focused question; otherwise make the assumption explicit and continue.

## Deliver and verify

For generated code, make the input tables and expected output clear. Include small synthetic inputs when a standalone runnable example is useful; otherwise identify the existing variables the snippet uses.

For a pipeline change, check the affected output columns and rows, table-name dependencies, execution order, and join keys using a small relevant case. For an explanation, verify the relevant API contract without requiring execution. Report what was checked and any remaining uncertainty; do not claim unrun code was tested.
