//! Puts the Workbench inside `tl`, so that it serves its pages from anywhere. The files are embedded as they are,
//! and nothing is read through a link. Also names the SDK of Rust operations that belongs to this `tl`.
use std::collections::BTreeMap;
use std::fmt::Write;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::{env, fs};

type Result<T> = std::result::Result<T, String>;
/// By the path that serves them.
type Files = BTreeMap<String, PathBuf>;

/// What pages load. The server knows the same kinds.
const KINDS: [&str; 12] =
    ["html", "js", "mjs", "css", "scm", "json", "map", "svg", "png", "ico", "wasm", "woff2"];

/// Cargo looks through everything below a directory, and runs this again as long as the path does not exist.
fn track(path: &Path) {
    println!("cargo:rerun-if-changed={}", path.display());
}

/// A path of the repository, unless there is nothing. No part of it may be a link, which could lead outside.
fn inside(repository: &Path, path: &str) -> Result<Option<PathBuf>> {
    let mut at = repository.to_owned();
    for part in path.split('/') {
        at.push(part);
        match fs::symlink_metadata(&at) {
            Ok(found) if found.is_symlink() => return Err(format!("{} is a link", at.display())),
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(format!("{}: {error}", at.display())),
        }
    }
    Ok(Some(at))
}

fn required(repository: &Path, path: &str) -> Result<PathBuf> {
    inside(repository, path)?.ok_or_else(|| format!("{} is missing", repository.join(path).display()))
}

/// What is in a directory, by name. Hidden files are left out, because the server never shows them.
fn list(dir: &Path) -> Result<Vec<(String, PathBuf, bool)>> {
    let failed = |error| format!("{}: {error}", dir.display());
    let mut found = Vec::new();
    for entry in fs::read_dir(dir).map_err(failed)? {
        let entry = entry.map_err(failed)?;
        // This is the kind of the entry itself, also if it is a link.
        let (path, kind) = (entry.path(), entry.file_type().map_err(failed)?);
        let name = entry.file_name().into_string().map_err(|_| format!("{path:?} is not UTF-8"))?;
        if name.starts_with('.') {
            continue;
        }
        if name.contains('\\') || !(kind.is_dir() || kind.is_file()) {
            return Err(format!(
                "{} cannot be served, as it is a link or has an unsafe name",
                path.display()
            ));
        }
        found.push((name, path, kind.is_dir()));
    }
    Ok(found)
}

fn is(name: &str, kinds: &[&str]) -> bool {
    let kind = name.rsplit_once('.').map(|(_, kind)| kind);
    kind.is_some_and(|kind| kinds.contains(&kind)) && !name.ends_with(".test.js")
}

/// Everything below `dir` that pages load. The licenses of `assets` are not served, but have to come along.
fn tree(dir: &Path, prefix: &str, files: &mut Files) -> Result<()> {
    for (name, path, directory) in list(dir)? {
        let served = format!("{prefix}/{name}");
        if directory {
            if !matches!(name.as_str(), "test" | "tests" | "node_modules") {
                tree(&path, &served, files)?;
            }
        } else if is(&name, &KINDS) || prefix == "assets" && is(&name, &["LICENSE"]) {
            files.insert(served, path);
        }
    }
    Ok(())
}

/// Files of these kinds directly in `dir`, which also has other things.
fn top(dir: &Path, prefix: &str, kinds: &[&str], files: &mut Files) -> Result<()> {
    for (name, path, directory) in list(dir)? {
        if !directory && is(&name, kinds) {
            files.insert(format!("{prefix}{name}"), path);
        }
    }
    Ok(())
}

pub fn collect(repository: &Path) -> Result<Files> {
    let (page, mut files) = ("ui/workbench/index.html", Files::new());
    if inside(repository, page)?.is_none() {
        track(&repository.join(page));
        println!("cargo:warning=there is no {page} in {}, so tl has no Workbench", repository.display());
        return Ok(files);
    }
    let grammar = "editors/tree-sitter-tlane/queries/highlights.scm";
    let [ui, sdk, grammar] = ["ui", "sdks/js", grammar].map(|path| {
        track(&repository.join(path));
        required(repository, path)
    });
    top(&ui?, "", &["html", "js", "mjs", "css"], &mut files)?;
    top(&sdk?, "workbench/sdk/", &["js"], &mut files)?;
    files.insert("highlights.scm".into(), grammar?);
    for name in ["workbench", "ide", "assets"] {
        tree(&required(repository, &format!("ui/{name}"))?, name, &mut files)?;
    }
    Ok(files)
}

/// FNV-1a with 128 bits. It only has to tell builds apart.
struct Digest(u128);

impl Digest {
    fn new() -> Self {
        Self(0x6c62_272e_07bb_0142_62b8_2175_6295_c58d)
    }

    fn add(&mut self, bytes: &[u8]) {
        // With the length first, no two lists of files read the same.
        for byte in (bytes.len() as u64).to_le_bytes().iter().chain(bytes) {
            self.0 = (self.0 ^ u128::from(*byte)).wrapping_mul(0x0000_0000_0100_0000_0000_0000_0000_013b);
        }
    }
}

/// The sources of a crate below `dir`.
fn sources(dir: &Path, prefix: &str, files: &mut Files) -> Result<()> {
    for (name, path, directory) in list(dir)? {
        let named = format!("{prefix}/{name}");
        if directory {
            sources(&path, &named, files)?;
        } else if is(&name, &["rs"]) || name == "Cargo.toml" {
            files.insert(named, path);
        }
    }
    Ok(())
}

/// Names the SDK that Rust operations are linked with by its sources. Every machine with this `tl` knows it, also one
/// without the library.
pub fn fingerprint(repository: &Path) -> Result<String> {
    let (mut files, mut digest) = (Files::new(), Digest::new());
    for path in ["crates/worker/rs-worker", "crates/worker/rs-worker-derive"] {
        track(&repository.join(path));
        sources(&required(repository, path)?, path, &mut files)?;
    }
    for (name, path) in files {
        digest.add(name.as_bytes());
        digest.add(&fs::read(&path).map_err(|error| format!("{}: {error}", path.display()))?);
    }
    Ok(format!("{:032x}", digest.0))
}

fn embed(repository: &Path, out: &Path) -> Result<()> {
    let mut digest = Digest::new();
    let mut code = String::from("pub static BUNDLE: &[(&str, &[u8])] = &[\n");
    for (served, path) in collect(repository)? {
        let bytes = fs::read(&path).map_err(|error| format!("{}: {error}", path.display()))?;
        digest.add(served.as_bytes());
        digest.add(&bytes);
        let source = path.to_str().ok_or_else(|| format!("{path:?} is not UTF-8"))?;
        writeln!(code, "    ({served:?}, include_bytes!({source:?})),").map_err(|error| error.to_string())?;
    }
    let tag = format!("\"{:032x}\"", digest.0);
    writeln!(code, "];\npub const ETAG: &str = {tag:?};").map_err(|error| error.to_string())?;
    fs::write(out, code).map_err(|error| format!("{}: {error}", out.display()))
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let variable = |name| PathBuf::from(env::var_os(name).expect("Cargo sets it"));
    let package = variable("CARGO_MANIFEST_DIR");
    // A package outside of the repository may have fewer directories above it.
    let repository = package.ancestors().nth(3).unwrap_or(&package);
    match fingerprint(repository) {
        Ok(sdk) => println!("cargo:rustc-env=TL_RS_WORKER_FINGERPRINT={sdk}"),
        Err(error) => panic!("cannot read the SDK of Rust operations: {error}"),
    }
    if env::var_os("CARGO_FEATURE_EMBED_UI").is_none() {
        return;
    }
    if let Err(error) = embed(repository, &variable("OUT_DIR").join("workbench_assets.rs")) {
        panic!("cannot embed the Workbench: {error}");
    }
}
