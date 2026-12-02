---
title: mfd sql-help
description: List the SQL statements mfd query accepts, or export that reference to a file.
---

# mfd sql-help

Print help for the SQL that [`mfd query`](/cli/query) and [`mfd serve`](/cli/serve) accept. Use it when you are writing a statement and want the grammar, not a general warehouse tutorial.

## Usage

```bash
mfd sql-help [--command "<SQL>"] [--output <path>] [--format md|html|json]
```

## Options

| Option | Required | Description |
|---|---|---|
| `--command`, `-c` | No | Help for one statement. Omit to list every statement. |
| `--output`, `-o` | No | Write the reference to a file instead of stdout. |
| `--format`, `-f` | No | `md` (default), `html`, or `json`. |

## Examples

List every statement:

```bash
mfd sql-help
```

Help for one command:

```bash
mfd sql-help --command "ENABLE PIPELINE"
```

Write a markdown file you can keep next to a runbook:

```bash
mfd sql-help --output sql-reference.md --format md
```

## Next steps

- [mfd query](/cli/query)
- [Stream SQL](/concepts/stream-sql)
- [mfd serve](/cli/serve)
- [Streamhouse](/concepts/datalake)
