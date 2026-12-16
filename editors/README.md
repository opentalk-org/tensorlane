# Tensorlane editors

Open a repository containing `tl.toml` with `tl` on your editor's PATH.
The extensions start `tl lsp` over standard input and output. Tree-sitter
handles syntax locally. The language server supplies semantic tokens and
repo-wide navigation, diagnostics, hover and inlay hints.

## Grammar and tests

From the repository root, with Node.js, npm, Python 3 and a C compiler installed, run

```sh
npm ci --prefix editors/tree-sitter-tlane
npm test --prefix editors/tree-sitter-tlane
```

The test builds the parser in a temporary directory, runs the corpus and
all `.tlane` files in `docs/example`, exercises incremental edits, checks
highlight and SQL injection ranges, and rejects an unterminated SQL template.
For a real Neovim 0.11+ and `tl lsp` smoke test on Linux, also run

```sh
cargo build -p tl-cli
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

## Zed

Install the local dev extension by selecting `editors/zed` in Zed's
**Install Dev Extension** picker. To verify the standalone extension build
from the repository root, run

```sh
rustup target add wasm32-wasip1
cargo build --manifest-path editors/zed/Cargo.toml --target wasm32-wasip1
```
