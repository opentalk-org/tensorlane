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
cc -O2 -shared -fPIC -Isrc src/parser.c src/scanner.c -o "$config/parser/tlane.so"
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

Build `tl` from the same checkout as the extension. The local inspector uses its
private editor protocol. To run Python operations the owner needs the
[installed Python worker](../docs/cli.md#walkthrough) in its environment.

- **Show Pipeline Graph** opens a graph for the active pipeline. Click a field
  to follow its inputs, right-click for actions or double-click to open source.
  When several table names share an operation, select the node and use **Table
  view** to see the fields and order exposed by each `pick` or `omit`.
- **Check Project** validates a saved project. **Generate Types and Check** writes generated types.
- **Show Plan Diff** explains the current branch and upstream reasons. The status
  bar shows operation counts. Input row bounds include possible reuse.
- **Source Control** shows changes for the active saved pipeline. Click a code
  change to compare the branch head's archived source with the working tree.
  Downstream changes open the plan. Enter a run message and press Ctrl+Enter
  (Cmd+Enter on macOS) to review and confirm a run. Tensorlane History opens
  recorded runs. This leaves Git staging alone. Set `tensorlane.sourceControl`
  to false to hide the integration.
- **Inspect Stored Table** pins a commit. Filter pages, run SQL, inspect nested
  values and media, compare revisions or export the visible page. The SQL console
  limits input scans and returns at most 501 rows. Use `tl sql` for larger queries.
  Trace a row through up to 12 verified parent steps, including filtered rows,
  expansions and repeated unions. Tracing stops when the stored evidence cannot
  identify a parent. For supported Python calls, copy the scalar inputs and
  replay the call from the revision shown in the snippet.
- **Tensorlane** in the Activity Bar includes the project, pipelines, jobs and
  workers. Select a store, branch or historical commit under Projects. Right-click
  a named table for KEEP, REFRESH and seed options. Execution requires confirmation.
  In a run, open the archived source, compare to the working tree or view a previous attempt.
- **Connect Workbench** takes an origin, optional hosted project and session token.
  Use HTTPS or loopback HTTP. Tokens stay in memory. Hosted inspection requires
  a service implementing the [Workbench routes](../docs/cli.md#workbench).

### Hover

Language assistance and source navigation stay local. In a trusted project,
`tensorlane.autoPlan` enables background planning of saved source. It can start
a local owner and initialize a store. Disable it for manual planning.
`tensorlane.hoverRows` enables bounded samples of verified stored values.
A local preview shows up to five rows and six columns. The host checks the
plan, head, producer identities and column versions. An edit, incomplete
producer or changed plan suppresses values. Inspect an explicitly labelled
snapshot separately. Hover never runs pipeline code or starts a job.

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
| `tensorlane/source` | `{textDocument, path}` | Read-only module text from the checked dependency snapshot |
| `tensorlane/target` | `{textDocument, position}` | `{file, key, id, producer, ops, column}` for a stored target, or `null` when unresolved or temporary |

The target's `id` identifies the row domain. For a computed column, `producer` identifies
the operation that wrote the value. `ops` maps every producing node ID to its operation hash.

For graphs, match input edges by producer `id`, `port` and column `ordinal`.
Several outputs can each have a physical field called `value`. Display the field's
`binding` when present. For example, `ipa_edits` and `ipa_chars` name separate
outputs of the same call. Keep the physical field name for queries. The
[shared graph model](../ui/ide/topology.js) maps these identities to visible
columns even when a projection reorders them.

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

Native JavaScript hosts can use [localClient](../ui/ide/client.js) with
[plan presentation](../ui/ide/plan.js) and [pinned reads](../ui/ide/data.js).
Use a separate session per trusted project and store. Close it when leaving that
scope. Always obtain a fresh owner plan and require explicit consent before
submitting work. Keep live previews separate from historical inspection.

Run from the repository root after installing the extension dependencies.

```sh
cargo build --locked -p tl
cargo test --locked -p tl-lang --test editor --test lsp
python3 editors/tests/protocol.py target/debug/tl
npm test --prefix editors/vscode
node editors/tests/workflows.mjs target/debug/tl
# Requires TL_WORKER_PYTHON pointing at the installed worker environment.
node editors/tests/execution.mjs target/debug/tl
node editors/tests/lineage.mjs target/debug/tl
```

For an optional host test, append `--vscode /path/to/code` to the Python command.
Use the editor executable with a display available. The test uses an isolated profile
and tests both a single repository and two repositories under one workspace folder.

For the installed VSIX test, use a dedicated extensions directory containing
the packaged extension, a display and the same worker environment.

```sh
npm ci --prefix ui
node editors/tests/desktop.mjs /path/to/Code target/debug/tl /path/to/extensions /tmp/screenshots
```

## Zed

Install the local dev extension by selecting `editors/zed` in Zed's
**Install Dev Extension** picker. To verify the standalone extension build
from the repository root, run

```sh
rustup target add wasm32-wasip1
cargo build --locked --manifest-path editors/zed/Cargo.toml --target wasm32-wasip1
```


The standalone build produces a core module. To package a component for an
extension host such as Zed 1.3.6, use the Preview 2 target.

```sh
rustup target add wasm32-wasip2
cargo build --locked --manifest-path editors/zed/Cargo.toml --target wasm32-wasip2
```

With the default Cargo output directory, the component is
`editors/zed/target/wasm32-wasip2/debug/tensorlane_zed.wasm`.
An installed bundle uses the filename `extension.wasm` next to
`extension.toml` and the `languages` directory. Put `tl` on the workspace
PATH. The [verification index](../docs/verification.md) describes the host checks.
