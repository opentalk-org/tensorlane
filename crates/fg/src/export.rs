//! `fg export`: bundle a `.tlane`/`.trun` project and its referenced `[sources]` into a self-contained directory.

use clap::ArgMatches;
use fg_lane::{FgManifest, Item};
use fg_model::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

fn io_err<'a>(op: &'a str, p: &'a Path) -> impl FnOnce(std::io::Error) -> Error + 'a {
    move |e| Error::Failed(format!("{op} {}: {e}", p.display()))
}
fn canon_or(p: &Path) -> PathBuf {
    std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf())
}

/// Execute `fg export <file> --out <dir> [--allow-local]`.
pub(crate) fn cmd_export(m: &ArgMatches) -> Result<i32> {
    let entry = Path::new(m.get_one::<String>("file").expect("required"));
    let out = Path::new(m.get_one::<String>("out").expect("required"));
    let (files, sources) = export_project(entry, out, m.get_flag("allow_local"))?;
    println!("exported {files} file(s) and {sources} source(s) to {}", out.display());
    Ok(0)
}

/// Copy all project `.tlane`/`.trun`/`.tvar` and reached local `.py` files into `out_dir` and emit a pruned `fg.toml`.
pub(crate) fn export_project(entry: &Path, out_dir: &Path, allow_local: bool) -> Result<(usize, usize)> {
    let manifest = FgManifest::load(
        &canon_or(entry)
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map(Path::to_path_buf)
            .or_else(|| std::env::current_dir().ok())
            .unwrap_or_else(|| PathBuf::from(".")),
    );
    if !allow_local && manifest.has_local_overrides() {
        return Err(Error::Invalid("refusing export while fg.local.toml overrides are active (remove fg.local.toml or pass --allow-local)".into()));
    }
    let resolved = fg_lane::load_project(entry).map_err(|e| Error::Failed(e.to_string()))?;
    let entry_dir = resolved.entry.parent().unwrap_or_else(|| Path::new(".")).to_path_buf();
    let root = manifest.root.as_deref().map(canon_or).unwrap_or_else(|| canon_or(&entry_dir));
    std::fs::create_dir_all(out_dir).map_err(io_err("create", out_dir))?;

    let (mut used, mut copied) = (BTreeSet::new(), BTreeSet::new());
    for file in resolved.files.into_iter().collect::<BTreeSet<_>>() {
        let cf = canon_or(&file);
        let Ok(rel) = cf.strip_prefix(&root).or_else(|_| file.strip_prefix(&root)) else { continue };
        let src = std::fs::read_to_string(&file).map_err(io_err("read", &file))?;
        let dest = out_dir.join(rel);
        copy_bytes(&dest, src.as_bytes())?;
        copied.insert(dest);
        if matches!(file.extension().and_then(|s| s.to_str()), Some("tlane" | "trun" | "lane"))
            && let Ok(parsed) = fg_lane::parse(&src)
        {
            for item in &parsed.items {
                let spec = match item {
                    Item::ModImport { path, .. } | Item::Vars { path, .. } => path.as_str(),
                    Item::PyImport { source, .. } => source.as_str(),
                    _ => continue,
                };
                if let Some(n) = named_source(spec).filter(|n| manifest.sources.contains_key(*n)) {
                    used.insert(n.to_owned());
                }
            }
        }
    }
    copy_reached_local_py(&resolved.items, (&entry_dir, &root, out_dir), &mut copied)?;

    let mut exported = BTreeMap::new();
    for name in &used {
        let Some(target) = manifest.sources.get(name) else { continue };
        let src_path =
            if Path::new(target).is_absolute() { PathBuf::from(target) } else { root.join(target) };
        let val = if !target.starts_with("git:") && !target.starts_with("github:") && src_path.exists() {
            let rel = format!("_vendor/{name}");
            copy_vendor_tree(&src_path, &out_dir.join(&rel))?;
            rel
        } else {
            target.clone()
        };
        exported.insert(name.clone(), val);
    }
    let toml_path = out_dir.join("fg.toml");
    std::fs::write(&toml_path, render_pruned_manifest(&manifest, &exported)?)
        .map_err(io_err("write", &toml_path))?;
    Ok((copied.len(), used.len()))
}

fn copy_bytes(dest: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(p) = dest.parent() {
        std::fs::create_dir_all(p).map_err(io_err("create", p))?;
    }
    std::fs::write(dest, bytes).map_err(io_err("write", dest))
}
fn copy_file(src: &Path, dst: &Path) -> Result<()> {
    copy_bytes(dst, &std::fs::read(src).map_err(io_err("read", src))?)
}
fn copy_reached_local_py(
    items: &[Item],
    (entry, root, out): (&Path, &Path, &Path),
    copied: &mut BTreeSet<PathBuf>,
) -> Result<()> {
    let mut copy_under = |p: &Path| -> Result<()> {
        let c = canon_or(p);
        if let Ok(rel) = c.strip_prefix(root)
            && c.is_file()
            && copied.insert(out.join(rel))
        {
            copy_file(&c, &out.join(rel))?;
        }
        Ok(())
    };
    for item in items {
        let Item::PyImport { source, items: syms, .. } = item else { continue };
        if source.starts_with("git:") || source.starts_with("github:") || named_source(source).is_some() {
            continue;
        }
        let Ok(py_path) = fg_lane::resolve_py_source(source, entry) else { continue };
        if py_path.is_file() {
            copy_under(&py_path)?;
        }
        let py_root = if py_path.is_dir() { py_path.as_path() } else { py_path.parent().unwrap_or(entry) };
        for sym in syms {
            for label in fg_lane::op_key_for_path(&py_path, &sym.name).map_or_else(Vec::new, |(_, r)| r) {
                let Some((rel, _)) = label.rsplit_once(':') else { continue };
                if let Some(c) =
                    [py_root.join(rel), entry.join(rel), root.join(rel)].into_iter().find(|p| p.is_file())
                {
                    copy_under(&c)?;
                }
            }
        }
    }
    Ok(())
}
fn copy_vendor_tree(src: &Path, dst: &Path) -> Result<()> {
    const SKIP: [&str; 5] = [".git", "__pycache__", ".venv", "target", "node_modules"];
    if src.is_file() {
        return copy_file(src, dst);
    }
    std::fs::create_dir_all(dst).map_err(io_err("create", dst))?;
    let mut entries: Vec<_> =
        std::fs::read_dir(src).map_err(io_err("read_dir", src))?.filter_map(|e| e.ok()).collect();
    entries.sort_by_key(|e| e.path());
    for entry in entries {
        let (name, p) = (entry.file_name(), entry.path());
        if p.is_dir() {
            if !SKIP.contains(&name.to_string_lossy().as_ref()) {
                copy_vendor_tree(&p, &dst.join(&name))?;
            }
        } else {
            copy_file(&p, &dst.join(&name))?;
        }
    }
    Ok(())
}
fn named_source(spec: &str) -> Option<&str> {
    if spec.starts_with("git:") || spec.starts_with("github:") || spec.contains("://") {
        return None;
    }
    let (name, rel) = spec.split_once(':')?;
    let win = name.len() == 1
        && name.as_bytes()[0].is_ascii_alphabetic()
        && matches!(rel.as_bytes().first(), Some(b'\\' | b'/'));
    (!name.is_empty() && !name.contains('/') && !name.contains('\\') && !win).then_some(name)
}
fn render_pruned_manifest(manifest: &FgManifest, sources: &BTreeMap<String, String>) -> Result<String> {
    let q = |s: &str| serde_json::to_string(s).map_err(|e| Error::Failed(e.to_string()));
    let bare =
        |k: &str| !k.is_empty() && k.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    let fk = |k: &str| if bare(k) { Ok(k.to_owned()) } else { q(k) };
    let mut out = String::from("[sources]\n");
    for (n, t) in sources {
        out.push_str(&format!("{} = {}\n", fk(n)?, q(t)?));
    }
    for (n, p) in &manifest.profiles {
        out.push_str(&format!("\n[profiles.{}]\n", fk(n)?));
        for (k, v) in [("store", &p.store), ("cluster", &p.cluster), ("project", &p.project)] {
            if let Some(v) = v {
                out.push_str(&format!("{k} = {}\n", q(v)?));
            }
        }
    }
    for cg in &manifest.codegen {
        out.push_str("\n[[codegen]]\n");
        for (k, v) in [("file", &cg.file), ("out", &cg.out), ("style", &cg.style)] {
            if !v.is_empty() {
                out.push_str(&format!("{k} = {}\n", q(v)?));
            }
        }
    }
    Ok(out)
}

pub(crate) fn cmd_codegen(m: &clap::ArgMatches) -> fg_model::Result<i32> {
    let run_one = |f: &std::path::Path, o: &std::path::Path, s: &str| -> fg_model::Result<()> {
        let style = fg_lane::CodegenStyle::parse(s).map_err(fg_model::Error::Invalid)?;
        let rep = fg_lane::generate_python_file(f, o, style).map_err(crate::lane::fail)?;
        println!("generated {} types -> {}", rep.type_count, rep.out_file.display());
        Ok(())
    };
    if !m.get_flag("all") {
        run_one(
            std::path::Path::new(crate::lane::req_str(m, "file")),
            std::path::Path::new(crate::lane::req_str(m, "out")),
            crate::lane::req_str(m, "style"),
        )?;
        return Ok(0);
    }
    let cwd = std::env::current_dir().map_err(|e| crate::lane::fail(format!("cwd: {e}")))?;
    let man = fg_lane::FgManifest::load(&cwd);
    let base = man
        .root
        .as_deref()
        .ok_or_else(|| crate::lane::inv("fg.toml not found in current or parent directories"))?;
    if man.codegen.is_empty() {
        return Err(crate::lane::inv(format!("no [[codegen]] entries found in {}/fg.toml", base.display())));
    }
    for e in &man.codegen {
        if e.file.is_empty() || e.out.is_empty() {
            return Err(crate::lane::inv("[[codegen]] entry in fg.toml missing 'file' or 'out'"));
        }
        run_one(&base.join(&e.file), &base.join(&e.out), &e.style)?;
    }
    Ok(0)
}

pub(crate) fn collect_lane_files(
    path: &std::path::Path,
    out: &mut Vec<std::path::PathBuf>,
) -> fg_model::Result<()> {
    if path.is_file() {
        out.push(path.to_path_buf());
        return Ok(());
    }
    if !path.is_dir() {
        return Err(crate::lane::inv(format!("path not found: {}", path.display())));
    }
    let rd = std::fs::read_dir(path)
        .map_err(|e| crate::lane::fail(format!("read_dir {}: {e}", path.display())))?;
    let mut ps: Vec<_> = rd.filter_map(|e| e.ok().map(|e| e.path())).collect();
    ps.sort();
    let skip = |n: &str| n.starts_with('.') || matches!(n, "target" | "node_modules" | "__pycache__");
    for p in ps {
        let ns = p.file_name().map(|n| n.to_string_lossy()).unwrap_or_default();
        if p.is_dir() && !skip(&ns) {
            collect_lane_files(&p, out)?;
        } else if !p.is_dir() && matches!(p.extension().and_then(|e| e.to_str()), Some("tlane" | "trun")) {
            out.push(p);
        }
    }
    Ok(())
}

pub(crate) fn format_paths(files: &[std::path::PathBuf], check_only: bool) -> fg_model::Result<usize> {
    let mut changed = 0usize;
    for p in files {
        let src = std::fs::read_to_string(p)
            .map_err(|e| crate::lane::fail(format!("read {}: {e}", p.display())))?;
        let fmt = fg_lane::fmt::format_source(&src);
        if fmt != src {
            changed += 1;
            if check_only {
                println!("{}", p.display());
            } else {
                std::fs::write(p, &fmt)
                    .map_err(|e| crate::lane::fail(format!("write {}: {e}", p.display())))?;
            }
        }
    }
    Ok(changed)
}
