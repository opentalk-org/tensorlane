//! `fg.toml` and `fg.local.toml` manifest loader, named sources, profiles, and git cache resolver.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProfileConfig {
    pub store: Option<String>,
    pub cluster: Option<String>,
    pub project: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodegenTarget {
    pub file: String,
    pub out: String,
    pub style: String,
}

impl Default for CodegenTarget {
    fn default() -> Self {
        Self { file: String::new(), out: String::new(), style: "dataclass".into() }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FgManifest {
    pub root: Option<PathBuf>,
    pub sources: BTreeMap<String, String>,
    pub local_overrides: BTreeSet<String>,
    pub profiles: BTreeMap<String, ProfileConfig>,
    pub codegen: Vec<CodegenTarget>,
}

enum Section {
    None,
    Sources,
    Profile(String),
    Codegen,
    Other,
}

impl FgManifest {
    /// Load `fg.toml` and overlay `fg.local.toml` from outermost ancestor (up to `.git` or 8 parents)
    /// down to `start_dir`.
    pub fn load(start_dir: &Path) -> Self {
        let start = if start_dir.is_file() { start_dir.parent().unwrap_or(start_dir) } else { start_dir };
        let mut dirs = Vec::new();
        let mut cur = Some(start);
        for _ in 0..=8 {
            let Some(d) = cur else { break };
            dirs.push(d.to_path_buf());
            if d.join(".git").exists() {
                break;
            }
            cur = d.parent();
        }
        dirs.reverse();

        let mut manifest = Self::default();
        for (file, is_local) in [("fg.toml", false), ("fg.local.toml", true)] {
            for dir in &dirs {
                if let Ok(text) = std::fs::read_to_string(dir.join(file)) {
                    if manifest.root.is_none() {
                        manifest.root = Some(dir.clone());
                    }
                    manifest.apply_toml(&text, is_local);
                }
            }
        }
        manifest
    }

    pub fn has_local_overrides(&self) -> bool {
        !self.local_overrides.is_empty()
    }

    /// Resolve a source spec (`git:...`, `github:...`, `<name>:<rel>`, or local relative path).
    pub fn resolve_source_path(&self, spec: &str, base_dir: &Path) -> Result<PathBuf, String> {
        if spec.starts_with("git:") || spec.starts_with("github:") {
            return resolve_git_spec(spec);
        }
        if let Some((name, rel)) = split_named_source(spec) {
            let Some(target) = self.sources.get(name) else {
                return Err(format!(
                    "unknown source '{name}' in '{spec}' (define it under [sources] in fg.toml)"
                ));
            };
            let base = if target.starts_with("git:") || target.starts_with("github:") {
                resolve_git_spec(target)?
            } else {
                let tp = Path::new(target);
                if tp.is_absolute() {
                    tp.to_path_buf()
                } else {
                    self.root.as_deref().unwrap_or(base_dir).join(tp)
                }
            };
            let rel = rel.trim_start_matches('/');
            return Ok(if rel.is_empty() { base } else { base.join(rel) });
        }
        Ok(base_dir.join(spec))
    }

    fn apply_toml(&mut self, text: &str, is_local: bool) {
        let mut section = Section::None;
        for raw_line in text.lines() {
            let line = strip_toml_comment(raw_line).trim();
            if line.is_empty() {
                continue;
            }
            if line == "[[codegen]]" {
                self.codegen.push(CodegenTarget::default());
                section = Section::Codegen;
                continue;
            }
            if line.starts_with('[') && line.ends_with(']') {
                let hdr = line[1..line.len() - 1].trim();
                section = if hdr == "sources" {
                    Section::Sources
                } else if let Some(rest) = hdr.strip_prefix("profiles.") {
                    let name = unquote_toml(rest.trim());
                    if name.is_empty() { Section::Other } else { Section::Profile(name) }
                } else {
                    Section::Other
                };
                continue;
            }
            let Some((raw_k, raw_v)) = line.split_once('=') else { continue };
            let key = unquote_toml(raw_k.trim());
            let val = unquote_toml(raw_v.trim());
            if key.is_empty() {
                continue;
            }
            match &section {
                Section::Sources => {
                    self.sources.insert(key.clone(), val);
                    if is_local {
                        self.local_overrides.insert(key);
                    }
                }
                Section::Profile(name) => {
                    let prof = self.profiles.entry(name.clone()).or_default();
                    match key.as_str() {
                        "store" => prof.store = Some(val),
                        "cluster" => prof.cluster = Some(val),
                        "project" => prof.project = Some(val),
                        _ => {}
                    }
                }
                Section::Codegen => {
                    if let Some(target) = self.codegen.last_mut() {
                        match key.as_str() {
                            "file" => target.file = val,
                            "out" => target.out = val,
                            "style" => target.style = val,
                            _ => {}
                        }
                    }
                }
                Section::None | Section::Other => {}
            }
        }
    }
}

pub(crate) fn split_named_source(spec: &str) -> Option<(&str, &str)> {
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
    Some((name, rel))
}

pub(crate) fn is_source_spec(spec: &str) -> bool {
    spec.starts_with("git:") || spec.starts_with("github:") || split_named_source(spec).is_some()
}

fn parse_git_spec(spec: &str) -> Result<(String, String, Option<String>), String> {
    let (main, hash_sub) = match spec.split_once('#') {
        Some((m, s)) => (m, Some(s.trim_start_matches('/').to_string()).filter(|s| !s.is_empty())),
        None => (spec, None),
    };
    if let Some(rest) = main.strip_prefix("github:") {
        let bad = || format!("invalid github spec '{spec}': expected github:org/repo@ref[#subdir]");
        let (rp, rs) = rest.split_once('@').ok_or_else(bad)?;
        let (org, repo) = rp.split_once('/').ok_or_else(bad)?;
        if org.is_empty() || repo.is_empty() || repo.contains('/') || rs.is_empty() {
            return Err(bad());
        }
        let (rev, sub) = if hash_sub.is_some() {
            (rs, hash_sub)
        } else if let Some((r, s)) = rs.split_once('/') {
            (r, Some(s.trim_start_matches('/').to_string()).filter(|s| !s.is_empty()))
        } else {
            (rs, None)
        };
        if rev.is_empty() {
            return Err(bad());
        }
        return Ok((format!("https://github.com/{org}/{repo}.git"), rev.to_string(), sub));
    }
    if let Some(rest) = main.strip_prefix("git:") {
        let bad = || format!("invalid git spec '{spec}': expected git:<url>@<ref>[#subdir]");
        let (url, rev) = rest.rsplit_once('@').ok_or_else(bad)?;
        if url.is_empty() || rev.is_empty() || rev.contains(':') {
            return Err(bad());
        }
        return Ok((url.to_string(), rev.to_string(), hash_sub));
    }
    Err(format!("unsupported git spec '{spec}'"))
}

fn run_git(args: &[&str], label: &str) -> Result<(), String> {
    let out = Command::new("git")
        .env("GIT_TERMINAL_PROMPT", "0")
        .args(args)
        .output()
        .map_err(|e| format!("failed to run git {label}: {e}"))?;
    if out.status.success() {
        Ok(())
    } else {
        Err(format!("git {label} failed: {}", String::from_utf8_lossy(&out.stderr).trim()))
    }
}

fn resolve_git_spec(spec: &str) -> Result<PathBuf, String> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

    let (url, rev, sub) = parse_git_spec(spec)?;
    let hash = blake3::hash(format!("{url}@{rev}").as_bytes()).to_hex();
    let home = std::env::var_os("HOME").map(PathBuf::from).unwrap_or_else(std::env::temp_dir);
    let dest = home.join(".cache/fieldgraph/git").join(&hash[..16]);
    let refresh = std::env::var("FG_REFRESH_GIT").is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    let is_full_sha = rev.len() == 40 && rev.bytes().all(|b| b.is_ascii_hexdigit());

    if dest.exists() {
        if refresh && !is_full_sha {
            let dest_str = dest.to_string_lossy().into_owned();
            if run_git(
                &["-C", &dest_str, "fetch", "--depth", "1", "origin", &rev],
                &format!("refresh '{url}'"),
            )
            .is_ok()
            {
                let _ =
                    run_git(&["-C", &dest_str, "reset", "--hard", "FETCH_HEAD"], &format!("reset '{rev}'"));
            }
        }
    } else {
        let parent = dest.parent().ok_or_else(|| "invalid git cache path".to_string())?;
        std::fs::create_dir_all(parent).map_err(|e| format!("failed to create {}: {e}", parent.display()))?;
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp = parent.join(format!(".tmp-{}-{}-{seq}", &hash[..16], std::process::id()));
        let tmp_str = tmp.to_string_lossy().into_owned();
        if run_git(&["clone", "--depth", "1", "--branch", &rev, &url, &tmp_str], &format!("clone '{url}'"))
            .is_err()
        {
            let _ = std::fs::remove_dir_all(&tmp);
            if let Err(e) = run_git(&["clone", &url, &tmp_str], &format!("fetch '{url}'")).and_then(|()| {
                run_git(&["-C", &tmp_str, "checkout", &rev], &format!("checkout '{rev}' for '{url}'"))
            }) {
                let _ = std::fs::remove_dir_all(&tmp);
                return Err(e);
            }
        }
        if let Err(e) = std::fs::rename(&tmp, &dest) {
            let _ = std::fs::remove_dir_all(&tmp);
            if !dest.exists() {
                return Err(format!("failed to finalize git cache {}: {e}", dest.display()));
            }
        }
    }
    Ok(match sub {
        Some(s) => dest.join(s),
        None => dest,
    })
}

fn strip_toml_comment(line: &str) -> &str {
    let (mut in_dq, mut in_sq, mut esc) = (false, false, false);
    for (i, ch) in line.char_indices() {
        if esc {
            esc = false;
            continue;
        }
        if in_dq {
            if ch == '\\' {
                esc = true;
            } else if ch == '"' {
                in_dq = false;
            }
        } else if in_sq {
            if ch == '\'' {
                in_sq = false;
            }
        } else if ch == '"' {
            in_dq = true;
        } else if ch == '\'' {
            in_sq = true;
        } else if ch == '#' {
            return &line[..i];
        }
    }
    line
}

fn unquote_toml(s: &str) -> String {
    if let Some(inner) = s.strip_prefix('\'').and_then(|r| r.strip_suffix('\'')) {
        return inner.to_string();
    }
    let Some(inner) = s.strip_prefix('"').and_then(|r| r.strip_suffix('"')) else {
        return s.to_string();
    };
    let (mut out, mut chars) = (String::with_capacity(inner.len()), inner.chars());
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('t') => out.push('\t'),
            Some('r') => out.push('\r'),
            Some('"') => out.push('"'),
            Some('\\') => out.push('\\'),
            Some(other) => {
                out.push('\\');
                out.push(other);
            }
            None => out.push('\\'),
        }
    }
    out
}
