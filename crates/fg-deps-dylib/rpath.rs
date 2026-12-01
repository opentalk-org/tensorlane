//! Build script of the binaries that start outside Cargo (`fg`, and the Python extension that
//! maturin copies into `python/fieldgraph`): in a debug build their RUNPATH names
//! `target/debug/deps` (`libfg_deps_dylib.so`) and the toolchain's `libstd.so`.

use std::env;
use std::path::PathBuf;
use std::process::Command;

fn main() {
    println!("cargo::rerun-if-env-changed=RUSTC");
    if env::var_os("CARGO_CFG_DEBUG_ASSERTIONS").is_none() {
        return;
    }
    let out_dir = PathBuf::from(env::var_os("OUT_DIR").expect("OUT_DIR"));
    let deps = out_dir.ancestors().nth(3).expect("target/<profile>/build/<pkg>/out").join("deps");
    let libdir = Command::new(env::var_os("RUSTC").expect("RUSTC"))
        .args(["--print", "target-libdir"])
        .output()
        .expect("rustc --print target-libdir");
    let libdir = String::from_utf8(libdir.stdout).expect("UTF-8 libdir");
    // `$ORIGIN` first: the lead copies the dylib the extension was linked with next to it, so a later
    // cargo build that rewrites `deps/libfg_deps_dylib.so` cannot break the installed module.
    println!("cargo::rustc-link-arg=-Wl,-rpath,$ORIGIN:{}:{}", deps.display(), libdir.trim());
}
