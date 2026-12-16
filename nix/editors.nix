# Editor support for .tlane/.trun/.tvar: the tree-sitter grammar, the Neovim plugin with it, and a
# check that the grammar parses every pipeline file and manual example in the repository.
{
  pkgs,
  lib,
}:
let
  grammarSrc = ../editors/tree-sitter-tlane;

  tree-sitter-tlane = pkgs.tree-sitter.buildGrammar {
    language = "tlane";
    version = "0.1.0";
    src = grammarSrc;
  };

  # editors/nvim with the parser and queries in place. The language server is the `fg` on PATH
  # (or vim.g.tlane_fg); see editors/nvim/lsp/tlane.lua.
  tlane-nvim = pkgs.runCommand "tlane-nvim" { } ''
    cp -r ${../editors/nvim} $out
    chmod -R u+w $out
    rm -rf $out/parser $out/queries
    mkdir -p $out/parser $out/queries
    cp ${tree-sitter-tlane}/parser $out/parser/tlane.so
    cp -r ${grammarSrc + "/queries"} $out/queries/tlane
  '';

  corpus = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../editors/tree-sitter-tlane
      ../examples
      ../manual
    ];
  };

  check =
    pkgs.runCommandCC "tree-sitter-tlane-check"
      {
        nativeBuildInputs = [
          pkgs.tree-sitter
          pkgs.python3
        ];
      }
      ''
        export HOME=$TMPDIR
        cp -r ${corpus} src
        chmod -R u+w src
        cd src/editors/tree-sitter-tlane
        tree-sitter test
        bash ./check-corpus.sh
        touch $out
      '';
in
{
  inherit tree-sitter-tlane tlane-nvim check;
}
