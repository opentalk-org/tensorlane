//! `fg export`: bundle a `.tlane`/`.trun` project and its referenced `[sources]` into a self-contained directory.

use clap::ArgMatches;
use fg_lane::{FgManifest, Item};
use fg_model::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

/// Execute `fg export <file> --out <dir> [--allow-local]`.
pub(crate) fn cmd_export(m: &ArgMatches) -> Result<i32> {
    let entry = Path::new(m.get_one::<String>("file").expect("required"));
    let out = Path::new(m.get_one::<String>("out").expect("required"));
    let allow_local = m.get_flag("allow_local");
    let (files, sources) = export_project(entry, out, allow_local)?;
    println!("exported {files} file(s) and {sources} source(s) to {}", out.display());
    Ok(0)
}

/// Copy all project `.tlane`/`.trun`/`.tvar` and reached local `.py` files into `out_dir` and emit a pruned `fg.toml`.
pub(crate) fn export_project(entry: &Path, out_dir: &Path, allow_local: bool) -> Result<(usize, usize)> {
    let base_dir = manifest_base_dir(entry);
    let manifest = FgManifest::load(&base_dir);
    if !allow_local && manifest.has_local_overrides() {
        return Err(Error::Invalid(
            "refusing export while fg.local.toml overrides are active (remove fg.local.toml or pass --allow-local)"
                .into(),
        ));
    }

    let resolved = fg_lane::load_project(entry).map_err(|e| Error::Failed(e.to_string()))?;
    let entry_dir = resolved.entry.parent().unwrap_or_else(|| Path::new(".")).to_path_buf();
    let project_root = manifest
        .root
        .as_deref()
        .map(|r| std::fs::canonicalize(r).unwrap_or_else(|_| r.to_path_buf()))
        .unwrap_or_else(|| std::fs::canonicalize(&entry_dir).unwrap_or_else(|_| entry_dir.clone()));

    std::fs::create_dir_all(out_dir)
        .map_err(|e| Error::Failed(format!("create {}: {e}", out_dir.display())))?;

    let unique_files: BTreeSet<PathBuf> = resolved.files.into_iter().collect();
    let mut used_sources = BTreeSet::new();
    let mut copied_dests = BTreeSet::new();

    for file in &unique_files {
        let canon = std::fs::canonicalize(file).unwrap_or_else(|_| file.clone());
        let Ok(rel) = canon.strip_prefix(&project_root).or_else(|_| file.strip_prefix(&project_root)) else {
            continue;
        };
        let src = std::fs::read_to_string(file)
            .map_err(|e| Error::Failed(format!("read {}: {e}", file.display())))?;
        let dest = out_dir.join(rel);
        copy_bytes(&dest, src.as_bytes())?;
        copied_dests.insert(dest);

        if matches!(file.extension().and_then(|s| s.to_str()), Some("tlane" | "trun" | "lane"))
            && let Ok(parsed) = fg_lane::parse(&src)
        {
            collect_used_sources(&parsed.items, &manifest, &mut used_sources);
        }
    }

    copy_reached_local_py(&resolved.items, &entry_dir, &project_root, out_dir, &mut copied_dests)?;

    let mut exported_sources = BTreeMap::new();
    for name in &used_sources {
        let Some(target) = manifest.sources.get(name) else { continue };
        if target.starts_with("git:") || target.starts_with("github:") {
            exported_sources.insert(name.clone(), target.clone());
        } else {
            let src_path = if Path::new(target).is_absolute() {
                PathBuf::from(target)
            } else {
                project_root.join(target)
            };
            if src_path.exists() {
                let vendor_rel = format!("_vendor/{name}");
                let vendor_dest = out_dir.join(&vendor_rel);
                copy_vendor_tree(&src_path, &vendor_dest)?;
                exported_sources.insert(name.clone(), vendor_rel);
            } else {
                exported_sources.insert(name.clone(), target.clone());
            }
        }
    }

    let toml_text = render_pruned_manifest(&manifest, &exported_sources)?;
    let toml_path = out_dir.join("fg.toml");
    std::fs::write(&toml_path, toml_text)
        .map_err(|e| Error::Failed(format!("write {}: {e}", toml_path.display())))?;

    Ok((copied_dests.len(), used_sources.len()))
}

fn copy_bytes(dest: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| Error::Failed(format!("create {}: {e}", parent.display())))?;
    }
    std::fs::write(dest, bytes).map_err(|e| Error::Failed(format!("write {}: {e}", dest.display())))
}

fn copy_reached_local_py(
    items: &[Item],
    entry_dir: &Path,
    project_root: &Path,
    out_dir: &Path,
    copied_dests: &mut BTreeSet<PathBuf>,
) -> Result<()> {
    let mut copy_if_under_root = |p: &Path| -> Result<()> {
        let canon = std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
        if !canon.is_file() {
            return Ok(());
        }
        let Ok(rel) = canon.strip_prefix(project_root) else { return Ok(()) };
        let dest = out_dir.join(rel);
        if copied_dests.insert(dest.clone()) {
            let bytes =
                std::fs::read(&canon).map_err(|e| Error::Failed(format!("read {}: {e}", canon.display())))?;
            copy_bytes(&dest, &bytes)?;
        }
        Ok(())
    };
    for item in items {
        let Item::PyImport { source, items: syms, .. } = item else { continue };
        if source.starts_with("git:") || source.starts_with("github:") || named_source(source).is_some() {
            continue;
        }
        let Ok(py_path) = fg_lane::resolve_py_source(source, entry_dir) else { continue };
        if py_path.is_file() {
            copy_if_under_root(&py_path)?;
        }
        let py_root =
            if py_path.is_dir() { py_path.as_path() } else { py_path.parent().unwrap_or(entry_dir) };
        for sym in syms {
            if let Some((_, reached)) = fg_lane::op_key_for_path(&py_path, &sym.name) {
                for label in reached {
                    let Some((rel_file, _)) = label.rsplit_once(':') else { continue };
                    if let Some(cand) =
                        [py_root.join(rel_file), entry_dir.join(rel_file), project_root.join(rel_file)]
                            .into_iter()
                            .find(|p| p.is_file())
                    {
                        copy_if_under_root(&cand)?;
                    }
                }
            }
        }
    }
    Ok(())
}

fn copy_vendor_tree(src: &Path, dst: &Path) -> Result<()> {
    if src.is_file() {
        let bytes = std::fs::read(src).map_err(|e| Error::Failed(format!("read {}: {e}", src.display())))?;
        return copy_bytes(dst, &bytes);
    }
    std::fs::create_dir_all(dst).map_err(|e| Error::Failed(format!("create {}: {e}", dst.display())))?;
    let mut entries: Vec<_> = std::fs::read_dir(src)
        .map_err(|e| Error::Failed(format!("read_dir {}: {e}", src.display())))?
        .filter_map(|e| e.ok())
        .collect();
    entries.sort_by_key(|e| e.path());
    for entry in entries {
        let name = entry.file_name();
        let name_s = name.to_string_lossy();
        let p = entry.path();
        if p.is_dir() {
            if matches!(name_s.as_ref(), ".git" | "__pycache__" | ".venv" | "target" | "node_modules") {
                continue;
            }
            copy_vendor_tree(&p, &dst.join(&name))?;
        } else {
            let bytes = std::fs::read(&p).map_err(|e| Error::Failed(format!("read {}: {e}", p.display())))?;
            copy_bytes(&dst.join(&name), &bytes)?;
        }
    }
    Ok(())
}

fn manifest_base_dir(entry: &Path) -> PathBuf {
    std::fs::canonicalize(entry)
        .ok()
        .and_then(|p| p.parent().map(Path::to_path_buf))
        .or_else(|| entry.parent().filter(|p| !p.as_os_str().is_empty()).map(Path::to_path_buf))
        .or_else(|| std::env::current_dir().ok())
        .unwrap_or_else(|| PathBuf::from("."))
}

fn collect_used_sources(items: &[Item], manifest: &FgManifest, out: &mut BTreeSet<String>) {
    for item in items {
        let spec = match item {
            Item::ModImport { path, .. } | Item::Vars { path, .. } => path.as_str(),
            Item::PyImport { source, .. } => source.as_str(),
            _ => continue,
        };
        if let Some(name) = named_source(spec)
            && manifest.sources.contains_key(name)
        {
            out.insert(name.to_owned());
        }
    }
}

fn named_source(spec: &str) -> Option<&str> {
    if spec.starts_with("git:") || spec.starts_with("github:") || spec.contains("://") {
        return None;
    }
    let (name, rel) = spec.split_once(':')?;
    if name.is_empty() || name.contains('/') || name.contains('\\') {
        return None;
    }
    if name.len() == 1
        && name.as_bytes()[0].is_ascii_alphabetic()
        && (rel.starts_with('\\') || rel.starts_with('/'))
    {
        return None;
    }
    Some(name)
}

fn render_pruned_manifest(manifest: &FgManifest, sources: &BTreeMap<String, String>) -> Result<String> {
    let q = |s: &str| serde_json::to_string(s).map_err(|e| Error::Failed(e.to_string()));
    let fmt_key = |k: &str| if is_bare_toml_key(k) { Ok(k.to_string()) } else { q(k) };
    let mut out = String::from("[sources]\n");
    for (name, target) in sources {
        out.push_str(&format!("{} = {}\n", fmt_key(name)?, q(target)?));
    }
    for (name, prof) in &manifest.profiles {
        out.push_str(&format!("\n[profiles.{}]\n", fmt_key(name)?));
        if let Some(v) = &prof.store {
            out.push_str(&format!("store = {}\n", q(v)?));
        }
        if let Some(v) = &prof.cluster {
            out.push_str(&format!("cluster = {}\n", q(v)?));
        }
        if let Some(v) = &prof.project {
            out.push_str(&format!("project = {}\n", q(v)?));
        }
    }
    for cg in &manifest.codegen {
        out.push_str("\n[[codegen]]\n");
        if !cg.file.is_empty() {
            out.push_str(&format!("file = {}\n", q(&cg.file)?));
        }
        if !cg.out.is_empty() {
            out.push_str(&format!("out = {}\n", q(&cg.out)?));
        }
        if !cg.style.is_empty() {
            out.push_str(&format!("style = {}\n", q(&cg.style)?));
        }
    }
    Ok(out)
}

fn is_bare_toml_key(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}
