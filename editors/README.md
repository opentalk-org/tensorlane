# Tensorlane editors

Install the Tensorlane CLI on the machine running the editor extension.
The extensions start `tl lsp` over standard input and output. Tree-sitter
handles syntax locally. The language server supplies semantic tokens and
repo-wide navigation, diagnostics, hover and inlay hints.

## Grammar and tests

From the repository root, with Node.js, npm, Python 3 and a C compiler installed, run

```sh
npm ci --prefix editors/tree-sitter-tlane
npm test --prefix editors/tree-sitter-tlane
```

The test builds the parser in a temporary directory, runs the corpus, exercises incremental edits, checks
highlight and SQL injection ranges, and rejects an unterminated SQL template.
For a real Neovim 0.11+ and `tl lsp` smoke test on Linux, also run

```sh
cargo build -p tl
PATH="$PWD/target/debug:$PATH" npm test --prefix editors/tree-sitter-tlane -- --neovim
```

## Neovim 0.11+

The Lua file works alone for LSP. To install both it and the parser on Linux
after the grammar setup above, run from the repository root

```sh
config="${XDG_CONFIG_HOME:-$HOME/.config}/nvim"
mkdir -p "$config/plugin" "$config/parser" "$config/queries/tlane"
cp editors/neovim/tlane.lua "$config/plugin/"
cd editors/tree-sitter-tlane
./node_modules/.bin/tree-sitter generate --abi 14
cc -O2 -shared -fPIC -Isrc src/parser.c -o "$config/parser/tlane.so"
cp queries/*.scm "$config/queries/tlane/"
```

An installed Tree-sitter SQL parser enables highlighting inside SQL literals.
Tensorlane keeps ownership of the `${...}` interpolations.

## VS Code

From the repository root, set `PROJECT` to an absolute project path and run

```sh
npm ci --prefix editors/vscode
code --extensionDevelopmentPath="$PWD/editors/vscode" "$PROJECT"
```

Open a `.tlane` file in a trusted Git workspace. You can open a parent folder
containing multiple repositories. Each repository with open pipelines gets its own server.

VS Code looks for `tl` on the extension host's PATH, then in `~/.local/bin` and `~/.cargo/bin`.
For SSH, containers or WSL, install the CLI on the remote host. Set `tensorlane.executable`
in that host's settings to use a specific absolute path. Changing it restarts the server.
After installing the CLI, run **Tensorlane: Restart Language Server** to retry discovery.

The build copies the Workbench parser, highlighting query and graph assets into the extension.

- **Show Pipeline Graph** opens a local snapshot. Click an operation to reveal its declaration.
- **Check Project** checks the saved project. **Generate Types and Check** writes generated types.
- **Preview Stored Table (CLI)** runs a read-only `tl sql` query for three rows against the configured
  CLI store. It shows a separate timestamped sample. SQL alone cannot verify a live hover.
- **Connect Workbench** takes an origin, optional hosted project and session token. Use HTTPS
  or loopback HTTP. Tokens stay in memory. The browser inspector authenticates separately.
- Select a branch or commit in the Explorer. Inspect opens the pinned Workbench table.
  Keep and Refresh slice require confirmation and a compatible target at the branch head.
- Plan, Run, Retry and Cancel appear only when the installed CLI advertises those commands.
  The local tools build provides sql, check, fmt and lsp. The connected features need a running
  server implementing the [Workbench routes](../docs/cli.md#workbench).

### Hover

Local hover shows the inferred schema and invocation details. Connecting enables verified
status and server-supplied recompute counts. Enable `tensorlane.hoverRows` in user settings
for up to three rows. A column hover selects that column. A table hover shows at most six.

The host binds a preview to one branch head, document text, table and set of producing
operations. Dirty files, a changed version, incomplete producers or failed validation
suppress the live result. The host revalidates metadata after five seconds, bounds a row
response to 64 KiB and never follows media links. Historical results stay in Inspect.
Hover never runs pipeline code or starts a job.

## Custom editors

Run `tl lsp` over stdio in the repository root. Use file URIs, UTF-16 positions,
full document synchronization and pull diagnostics. Standard requests cover completion,
signature help, definitions, references, symbols, inlay hints, quick fixes, semantic
tokens, formatting and hover. Rename is limited to checked top-level table bindings.
A proposed edit must compile without changing the graph identities.

Check `capabilities.experimental.tensorlane.version` for version 1 before using extensions.

| Request | Parameters | Result |
| --- | --- | --- |
| `tensorlane/graph` | `{textDocument}` | File tables, schemas and their producer graph with input slots, output ports, identities and source ranges |
| `tensorlane/target` | `{textDocument, position}` | `{file, key, id, producer, ops, column}` for a stored target, or `null` when unresolved or temporary |

The target's `id` identifies the row domain. For a computed column, `producer` identifies
the operation that wrote the value. `ops` maps every producing node ID to its operation hash.

Set `initializationOptions.tensorlane.watchFiles` only if the host sends
`workspace/didChangeWatchedFiles` for dependency, configuration and checkout changes.
This permits reuse of a checked snapshot between edits. Otherwise the server rediscovers
the checkout for every request. Set `graphCommand` in the same object to enable code
lenses that invoke `tensorlane.graph` with the table key, node ID and temporary-output flag.

[protocol.py](tests/protocol.py) is a standalone stdio client. For JavaScript hosts,
[editor.js](../ui/editor.js) shares the authenticated Workbench client. Call
`workbench(origin, token, project)`, then `refresh(branch)`. Use `live()` and `verified`
before displaying status, `preview(target, text, signal)` for opt-in rows and `cancel()`
on invalidation. Discard replies when the document, connection or selection changes.
Keep credentials in the trusted host. Send only the graph projection to a webview.

Run from the repository root after installing the extension dependencies.

```sh
cargo build --locked -p tl
cargo test --locked -p tl-lang --test editor --test lsp
python3 editors/tests/protocol.py target/debug/tl
npm test --prefix editors/vscode
```

For an optional host test, append `--vscode /path/to/code` to the Python command.
Use the editor executable with a display available. The test uses an isolated profile
and tests both a single repository and two repositories under one workspace folder.

## Zed

Install the local dev extension by selecting `editors/zed` in Zed's
**Install Dev Extension** picker. To verify the standalone extension build
from the repository root, run

```sh
rustup target add wasm32-wasip1
cargo build --manifest-path editors/zed/Cargo.toml --target wasm32-wasip1
```
