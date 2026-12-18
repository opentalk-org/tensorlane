"""Run storage regressions with individual safety checks removed in a disposable checkout."""
from pathlib import Path
import os
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
CASES = [
    ("tl-storage", "local", "generations_fence_ranges_and_delete_even_for_identical_data",
     "local/mod.rs", "if !read.matches(&meta, length)", "if false"),
    ("tl-plan", "roots", "generation_and_probe_binding_guard_absent_and_recreated_heads",
     "lib.rs", "probe.binding != keys.binding", "false"),
    ("tl-store", "publication", "blob_pack_loss_revokes_its_consumers_only",
     "payload.rs", "if prior.is_none() {", "if true {"),
    ("tl-coord", "catalog", "stale_seal_cannot_be_published_after_an_edit",
     "history/proofs.rs", "if current != proof.dependencies {", "if false {"),
    ("tl-store", "publication", "racing_publications_and_aba",
     "history/publication.rs", "let head_changed = current != head;", "let head_changed = false;"),
    ("tl-store", "publication", "incomplete_or_wrong_git_cannot_replace_success",
     "history/publication.rs", "|| encode(&r.git)? != encode(&manifest.git)?", "|| false"),
    ("tl-store", "publication", "retirement_waits_for_scan_and_loss_revokes_proofs",
     "availability.rs", 'let _exclusive = self.readers.try_write().map_err(|_| invalid("reader holds a generation"))?;\n        let objects',
     "let objects"),
]


def check(root, case):
    package, suite, test, source, needle, replacement = case
    crate = "tl-store" if package == "tl-coord" else package
    path = root / "crates" / crate / "src" / source
    original = path.read_text()
    if original.count(needle) != 1:
        raise ValueError(f"{test} no longer locates exactly one guard")
    cmd = ["cargo", "test", "--offline", "--locked", "-p", package, "--test", suite, test, "--", "--exact"]
    for mutate in [False, True]:
        if mutate:
            path.write_text(original.replace(needle, replacement))
        result = subprocess.run(cmd, cwd=root, env={**os.environ, "CARGO_TARGET_DIR": str(root / "target")},
                                text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        expected = "FAILED" if mutate else "ok"
        if (result.returncode != 0) != mutate or f"test {test} ... {expected}" not in result.stdout:
            raise RuntimeError(result.stdout)
    path.write_text(original)
    print(f"{test} passed and detected guard removal", flush=True)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="tl-storage-proof-") as directory:
        root = Path(directory)
        for name in ("Cargo.toml", "Cargo.lock"):
            shutil.copyfile(ROOT / name, root / name)
        shutil.copytree(ROOT / "crates", root / "crates", ignore=shutil.ignore_patterns("target"))
        for case in CASES:
            check(root, case)
