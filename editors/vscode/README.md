# Tensorlane for VS Code

Write `.tlane` pipelines, run them and look at what they stored.

- Highlighting, completion, hovers, go to definition and diagnostics from `tl lsp`.
- Run, Plan and Inspect from the command palette; changed tables in Source Control.
- **Tensorlane: Show Pipeline Graph** opens the Workbench beside the editor. It works as in the browser. The VS Code icon beside a file opens it in the editor, and moving the editor's cursor selects the table.

## Requirements

A Git checkout with a Tensorlane project, a trusted workspace and a `tl` of the same build as the extension. The extension looks for `tl` on `PATH`, then in `~/.local/bin` and `~/.cargo/bin`. Set `tensorlane.executable` to use another.

## Install from this repository

The extension and `tl` change together, so install both at once:

```sh
cargo build --release --locked -p tl
npm ci --prefix editors/vscode
npm run install:local --prefix editors/vscode -- "$PWD/target/release/tl"
```

Set `tensorlane.executable` to the path it prints, then run **Developer: Reload Window**. Earlier versions keep their own `tl` under `~/.local/share/tensorlane/vscode/`.

## Develop

`npm test` packages the shared Workbench modules from `ui/` into `media/dist`, then runs the extension's tests. The last one opens the embedded Workbench in Chromium against `target/debug/tl` (or `TL_BIN`), so build that first.

To run the tests inside VS Code itself, give the program, not the `code` launcher (which returns before the tests run). Without a display, put `xvfb-run -a` in front.

```sh
python3 editors/tests/protocol.py target/debug/tl --vscode /usr/share/code/code
```
