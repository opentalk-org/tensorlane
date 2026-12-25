"""Build the grammar in a clean tree and run Tree-sitter against the corpus and inline syntax samples."""

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile


def verify_sql(cli, grammar, sample):
    # Even fragments belong to SQL. Odd fragments belong to Tensorlane.
    captures = sample.with_suffix(".scm")
    captures.write_text((grammar / "queries/injections.scm").read_text() + "\n(interpolation) @expr\n")
    span = re.compile(r"capture: \d+ - (\S+), start: \((\d+), (\d+)\), end: \((\d+), (\d+)\)")
    failures = []
    for parts in json.loads((grammar / "test/sql.json").read_text()):
        src = b"let view=sql`"
        expected = []
        for i, part in enumerate(parts):
            start = (src.count(b"\n"), len(src.rsplit(b"\n", 1)[-1]))
            src += part.encode()
            end = (src.count(b"\n"), len(src.rsplit(b"\n", 1)[-1]))
            expected.append(("expr" if i % 2 else "injection.content", *start, *end))
        sample.write_bytes(src + b"`\n")
        out = cli("query", "--captures", captures, sample, capture_output=True)
        actual = [(name, *map(int, coords)) for name, *coords in span.findall(out.stdout)]
        if actual != expected:
            failures.append((parts, expected, actual))
        else:
            cli("parse", "--quiet", sample)
    assert not failures, f"incorrect SQL injection ranges: {failures}"


def verify_projection(cli, sample):
    source = ("let pick = omit(rows.pick) pick { title, omit, } omit { omit }\n"
              "let omit = pick(pick)\n")
    sample.write_text(source)
    html = cli("highlight", "--html", "--css-classes", sample, capture_output=True).stdout
    for name in ("pick", "omit"):
        for role in ("keyword", "function", "variable"):
            capture = f"<span class='{role}'>{name}</span>"
            assert capture in html, (capture, html)
    for name in ("title", "pick", "omit"):
        capture = f"<span class='property'>{name}</span>"
        assert capture in html, (capture, html)
    cli("parse", "--quiet", sample, "--edits", f"{source.index('pick {')} 4 omit")
    # Repeated field names have syntax. The compiler diagnoses duplicates.
    sample.write_text("let x = rows pick { id, id }\n")
    cli("parse", "--quiet", sample)
    sample.write_text("let x = [...a, ...b] pick { id, id? }\n")
    cli("parse", "--quiet", sample)
    source = "let x = [...a, ...b] pick { id, aug?, text }\n"
    sample.write_text(source)
    html = cli("highlight", "--html", "--css-classes", sample, capture_output=True).stdout
    assert "<span class='property'>aug</span><span class='operator'>?</span>" in html, html
    edited = cli("parse", sample, "--edits", f"{source.index('?')} 1 ", capture_output=True)
    sample.write_text(source.replace("?", ""))
    assert edited.stdout == cli("parse", sample, capture_output=True).stdout
    source = "let x = [...a, ...b] pick { id as uid, aug? as flag }\n"
    sample.write_text(source)
    html = cli("highlight", "--html", "--css-classes", sample, capture_output=True).stdout
    for piece in (
        "<span class='property'>id</span> <span class='keyword'>as</span> <span class='property'>uid</span>",
        "<span class='property'>aug</span><span class='operator'>?</span> <span class='keyword'>as</span> <span class='property'>flag</span>",
    ):
        assert piece in html, (piece, html)
    source = (
        "store let store = f(x)\n"
        "disk let disk = g(store) extend { store = h(disk) store saved = k(disk) disk cached = m(disk) }\n"
        "tune store { persist = \"disk\" }\n"
    )
    sample.write_text(source)
    html = cli("highlight", "--html", "--css-classes", sample, capture_output=True).stdout
    for piece in (
        "<span class='keyword'>store</span> <span class='keyword'>let</span> <span class='variable'>store</span>",
        "<span class='keyword'>disk</span> <span class='keyword'>let</span> <span class='variable'>disk</span>",
        "<span class='property'>store</span> <span class='operator'>=</span>",
        "<span class='keyword'>store</span> <span class='property'>saved</span>",
        "<span class='keyword'>disk</span> <span class='property'>cached</span>",
    ):
        assert piece in html, (piece, html)


def verify(tmp, neovim):
    here = Path(__file__).resolve().parent
    grammar = tmp / here.name
    grammar.mkdir()
    for name in ("package.json", "tree-sitter.json", "grammar.js"):
        shutil.copy(here / name, grammar)
    (grammar / "src").mkdir()
    shutil.copy(here / "src/scanner.c", grammar / "src")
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
    sample = tmp / "sample.tlane"
    for expr in ['secret("KEY",)', '2E+2ms', '1.0e-3s',
                 r'f(t, @order="\u0069nput")', r'f(t, @order="re\u0061dy")']:
        sample.write_text(f"let value = {expr}\n")
        cli("parse", "--quiet", sample)
    sample.write_text('import "lib.tlane" as lib\nfrom "ops.py" import Score\nop score = Score()\n')
    output = cli("highlight", "--html", "--css-classes", sample, capture_output=True)
    for capture in ("<span class='module'>lib</span>", "<span class='function'>Score</span>"):
        assert capture in output.stdout, capture
    sample.write_text('let x=sql`SELECT id FROM ${src.table} WHERE x > ${floor} ORDER BY id`\n')
    cli("parse", "--quiet", sample, "--edits", "4 1 y")
    output = cli("query", "queries/injections.scm", sample, capture_output=True)
    assert output.stdout.count("injection.content") == 3, output.stdout
    for sql in ("SELECT id FROM ", " WHERE x > ", " ORDER BY id"):
        assert f"text: `{sql}`" in output.stdout, output.stdout
    verify_projection(cli, sample)
    verify_sql(cli, grammar, sample)
    sample.write_text('let x=sql`SELECT ${oops}\n')
    try:
        cli("parse", sample, capture_output=True)
    except subprocess.CalledProcessError as error:
        assert "ERROR" in error.stdout or "MISSING" in error.stdout, error
    else:
        raise AssertionError("Unterminated SQL accepted")
    invalid = json.loads((here / "test/invalid.json").read_text())
    accepted = []
    for source in invalid:
        sample.write_text(source)
        try:
            cli("parse", sample, capture_output=True)
        except subprocess.CalledProcessError as error:
            assert "ERROR" in error.stdout or "MISSING" in error.stdout, error
        else:
            accepted.append(source)
    assert not accepted, f"invalid syntax accepted by native parser: {accepted}"
    print("Highlighting, SQL injections, incremental edits and error handling passed")

    if neovim:
        runtime = tmp / "runtime"
        (runtime / "parser").mkdir(parents=True)
        shutil.copytree(grammar / "queries", runtime / "queries/tlane")
        run("cc", "-O2", "-shared", "-fPIC", "-Isrc", "src/parser.c", "src/scanner.c",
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
