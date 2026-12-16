#!/usr/bin/env bash
# Builds the tree-sitter parser (editors/tree-sitter-tlane) into editors/nvim/parser/tlane.so and
# links its queries into editors/nvim/queries/tlane, so editors/nvim works as a Neovim package
# straight from the checkout. Regenerates src/parser.c from grammar.js first.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$here/tree-sitter-tlane"
run() { if command -v tree-sitter >/dev/null && command -v node >/dev/null && command -v cc >/dev/null; then "$@"; else nix shell nixpkgs#tree-sitter nixpkgs#nodejs nixpkgs#gcc -c "$@"; fi; }
run tree-sitter generate
mkdir -p "$here/nvim/parser" "$here/nvim/queries"
run cc -O2 -shared -fPIC -I src src/parser.c src/scanner.c -o "$here/nvim/parser/tlane.so"
ln -sfn ../../tree-sitter-tlane/queries "$here/nvim/queries/tlane"
echo "built $here/nvim/parser/tlane.so"
