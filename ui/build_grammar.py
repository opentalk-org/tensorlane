"""Reproduce the checked-in WebAssembly and browser runtime using the editor grammar."""
from pathlib import Path
import shutil
import subprocess
import tempfile

ui = Path(__file__).resolve().parent
editor = ui.parent / "editors" / "tree-sitter-tlane"
modules = ui / "node_modules"
runtime = modules / "web-tree-sitter"
assets = ui / "assets"
assets.mkdir(exist_ok=True)
cli = editor / "node_modules/.bin/tree-sitter"
with tempfile.TemporaryDirectory() as temp:
    root = Path(temp)
    for name in ("grammar.js", "tree-sitter.json", "package.json"):
        shutil.copy(editor / name, root)
    subprocess.run([cli if cli.exists() else "tree-sitter", "generate", "--abi", "14"], cwd=root, check=True)
    # The browser Tree-sitter runtime supplies the allocator used for SQL tags.
    (root / "src/stdlib.h").write_text(
        "#include <stddef.h>\nvoid *realloc(void *, size_t);\nvoid free(void *);\n"
    )
    shutil.copy(editor / "src/scanner.c", root / "src")
    subprocess.run(["clang", "--target=wasm32-unknown-unknown", "-ffreestanding", "-fPIC",
                    "-nostdlib", "-O3", "-Isrc", "-c", "src/parser.c", "src/scanner.c"],
                   cwd=root, check=True)
    linker = shutil.which("wasm-ld")
    if not linker:
        lib = Path(subprocess.check_output(["rustc", "--print", "target-libdir"], text=True).strip())
        linker = lib.parent / "bin/gcc-ld/wasm-ld"
    (root / "imports").write_text("realloc\nfree\n")
    subprocess.run([linker, "-shared", "--no-entry", "--export=tree_sitter_tlane",
                    "--allow-undefined-file=imports", "parser.o", "scanner.o",
                    "-o", assets / "tlane.wasm"], cwd=root, check=True)
shutil.copyfile(runtime / "LICENSE", assets / "web-tree-sitter.LICENSE")
shutil.copyfile(runtime / "tree-sitter.wasm", assets / "tree-sitter.wasm")
subprocess.run([modules / ".bin/esbuild", runtime / "tree-sitter.js", "--minify", "--format=esm",
                "--outfile=" + str(assets / "tree-sitter.js")], check=True)
