# Fieldgraph (`.tlane`) for VS Code

Language support for Fieldgraph `.tlane` declarative dataflow files.

## Features

- **Syntax highlighting** for all `.tlane` constructs:
  - Keywords (`project`, `from`, `import`, `as`, `let`, `fn`, `return`, `loop`, `actor`, `sql`, `stream`, `tune`, `storage`, `worker`, `run`)
  - Distinct scopes for storage assignment sigils (`$~=`, `$=`, `~=`, `=`)
  - Embedded SQL inside `` sql`...` `` and `` sql(param = val)`...` `` with `${...}` interpolations, `@"tag"` version pins, and `:param` placeholders
  - `from[key = ...]` options, `split[Type]` selectors, type annotations (`: str`, `blob?`, `list[str]`), duration literals (`50ms`, `30s`, `10m`, `2h`), and size literals (`512MB`, `24GB`, `1TB`)
  - Built-ins (`python`, `remote`, `secret`, `env`, `param`, `Batch`, `none`, `true`, `false`), comments, strings, member access (`table.col`), and function calls
- **Language configuration**: line/block comments, bracket/quote/backtick auto-closing, indentation rules, and `#region` folding.
- **Snippets**: `table`, `sql`, `loop`, `actor`, `fn`, `worker`, `tune`, `run`, `pyimport`, `glob`.
- **Diagnostics problem matcher** (`$tlane-fg-check`) for `fg check` tasks.

## Local Installation

### Symlink into VS Code extensions (fastest for development)

```sh
ln -s "$(pwd)/editors/vscode-tlane" ~/.vscode/extensions/tlane
```

Reload VS Code (`Developer: Reload Window`).

### Package as a `.vsix`

```sh
cd editors/vscode-tlane
npx @vscode/vsce package
code --install-extension tlane-0.1.0.vsix
```

## Using `$tlane-fg-check` in `.vscode/tasks.json`

```json
{
  "version": "2.0.0",
  "tasks": [
    {
      "label": "fg check",
      "type": "shell",
      "command": "fg check",
      "problemMatcher": "$tlane-fg-check"
    }
  ]
}
```
