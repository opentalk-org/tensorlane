"""Build the grammar in a clean tree and run Tree-sitter against real projects."""

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile


def verify(tmp, neovim):
    here = Path(__file__).resolve().parent
    grammar = tmp / here.name
    grammar.mkdir()
    for name in ("package.json", "tree-sitter.json", "grammar.js"):
        shutil.copy(here / name, grammar)
    for name in ("queries", "test"):
        shutil.copytree(here / name, grammar / name)
    config = tmp / "config.json"
    config.write_text(json.dumps({"parser-directories": [str(tmp)]}))
    env = dict(os.environ, XDG_CACHE_HOME=str(tmp / "cache"))

    def run(*cmd, cwd=grammar, **kw):
        return subprocess.run(cmd, check=True, env=env, cwd=cwd, text=True, **kw)

    def cli(cmd, *args, **kw):
        return run("tree-sitter", cmd, "--config-path", config, *args, **kw)

    run("tree-sitter", "generate", "--abi", "14")
    cli("test")
    example = here.parents[1] / "docs/example"
    files = sorted(example.rglob("*.tlane"))
    assert files, f"Missing fixtures in {example}"
    cli("parse", "--quiet", "--time", "--stat", *files)
    output = cli("highlight", "--html", "--css-classes", *files, capture_output=True)
    for capture in ("<span class='module'>bge</span>", "<span class='function'>EmbedModel</span>"):
        assert capture in output.stdout, capture
    sample = tmp / "sample.tlane"
    sample.write_text('let x=sql`SELECT id FROM ${src.table} WHERE x > ${floor} ORDER BY id`\n')
    cli("parse", "--quiet", sample, "--edits", "4 1 y")
    output = cli("query", "queries/injections.scm", sample, capture_output=True)
    assert output.stdout.count("injection.content") == 3, output.stdout
    for sql in ("SELECT id FROM ", " WHERE x > ", " ORDER BY id"):
        assert f"text: `{sql}`" in output.stdout, output.stdout
    sample.write_text('let x=sql`SELECT ${oops}\n')
    try:
        cli("parse", sample, capture_output=True)
    except subprocess.CalledProcessError as error:
        assert "ERROR" in error.stdout or "MISSING" in error.stdout, error
    else:
        raise AssertionError("Unterminated SQL accepted")
    print("Highlighting, SQL injections, incremental edits and error handling passed")

    if neovim:
        runtime = tmp / "runtime"
        (runtime / "parser").mkdir(parents=True)
        shutil.copytree(grammar / "queries", runtime / "queries/tlane")
        run("cc", "-O2", "-shared", "-fPIC", "-Isrc", "src/parser.c",
            "-o", runtime / "parser/tlane.so")
        project = tmp / "project"
        project.mkdir()
        run("git", "init", "-q", cwd=project)
        (project / "tl.toml").write_text('[project]\nbranch="main"\n')
        (project / "demo.tlane").write_text("let x=[1,2]\nlet y=sql`SELECT value FROM ${x}`\n")
        for key in ("CONFIG", "DATA", "STATE"):
            env[f"XDG_{key}_HOME"] = str(tmp / key)
        env["TLANE_RUNTIME"] = str(runtime)
        env["TLANE_GLUE"] = str(here.parent / "neovim/tlane.lua")
        run("nvim", "--headless", "-u", "NONE", "-i", "NONE",
            "-c", "lua vim.opt.rtp:prepend(vim.env.TLANE_RUNTIME)",
            "-c", "lua dofile(vim.env.TLANE_GLUE)", "-c", "filetype on",
            "-c", "edit demo.tlane", "-c", f"luafile {here}/test/neovim.lua",
            cwd=project, timeout=15)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--neovim", action="store_true", help="Run the real tl lsp via Neovim")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        verify(Path(directory), args.neovim)
