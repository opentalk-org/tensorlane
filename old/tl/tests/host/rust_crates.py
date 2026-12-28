"""Build an operator that depends on a crate from the crates.io registry."""
import shutil


def test_registry_crate(cli, repo, base):
    """Cargo must use the user's own configuration and crate sources.

    A directory source stands in for crates.io, so the test needs no network.
    It lives in the user's Cargo home, outside everything a worker may read.
    """
    crate = base / "crates/tripler"
    (crate / "src").mkdir(parents=True)
    (crate / "Cargo.toml").write_text(
        '[package]\nname="tripler"\nversion="1.2.0"\nedition="2024"\nbuild="build.rs"\n'
    )
    # A build script runs a program from the user's PATH.
    (crate / "build.rs").write_text("""
fn main() {
    assert!(std::process::Command::new("rustc").arg("-V").status().unwrap().success());
    assert!(std::env::vars_os().all(|(name, _)| !name.to_string_lossy().starts_with("TL_")));
    println!("cargo::rustc-env=FACTOR=3");
}
""")
    (crate / "src/lib.rs").write_text(
        'pub fn triple(x: i64) -> i64 { x * env!("FACTOR").parse::<i64>().unwrap() }'
    )
    (crate / ".cargo-checksum.json").write_text('{"files":{}}')
    config = base / ".cargo/config.toml"
    config.parent.mkdir(exist_ok=True)
    assert not config.exists()
    config.write_text(
        '[source.crates-io]\nreplace-with="local"\n'
        f'[source.local]\ndirectory="{base / "crates"}"\n'
    )
    pkg = repo / "ops/registry"
    (pkg / "src").mkdir(parents=True)
    (pkg / "Cargo.toml").write_text(
        '[package]\nname="registry-op"\nversion="1.0.0"\nedition="2024"\n'
        '[dependencies]\ntripler="1"\n[workspace]\n'
    )
    source = "pub fn apply(x: i64) -> i64 { tripler::triple(x) }"
    (pkg / "src/lib.rs").write_text(source)
    (repo / "pipeline.tlane").write_text(
        'from "ops/registry/src/lib.rs" import apply\n'
        "let raw = [2, 7]\nlet tripled = apply(raw.value)\n"
    )
    target = "pipeline.tlane:tripled"
    assert cli("check", "--codegen", "--update-lock")["ok"]
    assert 'name = "tripler"' in (pkg / "Cargo.lock").read_text()
    done = cli("--locked", "run", target)
    assert done["status"] == "succeeded", done
    rows = cli("sql", f'SELECT value FROM "{target}" ORDER BY _pos')
    assert [row["value"] for row in rows] == [6, 21]

    # A version outside the lock is never picked up, and the failure says why.
    (crate / "Cargo.toml").write_text(
        '[package]\nname="tripler"\nversion="1.3.0"\nedition="2024"\nbuild="build.rs"\n'
    )
    (pkg / "src/lib.rs").write_text(source.replace("(x)", "(x + 1)"))
    failed = cli("--locked", "run", target, code=1)
    assert failed["status"] == "failed" and "Cargo.lock is out of date" in failed["error"], failed
    assert str(base) not in failed["error"], failed
    # Later checks resolve every package in the checkout.
    shutil.rmtree(pkg)
    config.unlink()
    print("Rust operator with a registry crate passed")
