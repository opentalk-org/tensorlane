//! Validation and comment-free text of `pixi.lock`, the pinned system packages of a repository.
//! Reads the block style that pixi writes. Any YAML that could hide a package source from
//! this line reader (aliases, tags, flow collections, continued scalars) is an error.
use crate::paths::{contained, file_url, remote};
use crate::{Hash, Map, Result, Set, Sources, basename, digest, invalid, parent, repo_path};
use yaml::{Line, canonical_lines, indent, item, scalar, split_key};

mod yaml;

/// The environment that pixi installs if no other is named.
pub(crate) const DEFAULT: &str = "default";

pub(crate) struct PixiLock {
    text: String,
    pub hash: Hash,
    environments: Set<String>,
}

impl PixiLock {
    pub fn new(file: &str, source: &str) -> Result<Self> {
        let lines = canonical_lines(source);
        let mut reader = Reader::default();
        for line in lines.iter().filter(|line| !line.literal) {
            reader.number = line.number;
            reader.line(file, line).map_err(|e| e.context(&format!("{file}:{}", reader.number)))?;
        }
        reader.finish_package().map_err(|e| e.context(&format!("{file}:{}", reader.number)))?;
        if !reader.sections.contains("version") {
            return Err(invalid(format!("{file}: expected positive lockfile version")));
        }
        if let Some((kind, source)) = reader.used.iter().find(|used| !reader.pinned.contains(*used)) {
            let name = basename(source);
            return Err(invalid(format!("{file}: {kind} package {name} has no pinned entry under packages")));
        }
        let text = lines.iter().flat_map(|line| [line.text, "\n"]).collect::<String>();
        Ok(Self { hash: digest("pixi-lock", [&text]), text, environments: reader.environments })
    }
}

/// Whether a lockfile is pixi's YAML (`version: 6`) and not TOML (`version = 1`).
pub fn is_pixi_lock(text: &str) -> bool {
    let version = text.lines().find_map(|line| line.strip_prefix("version"));
    version.is_some_and(|rest| rest.trim_start().starts_with(':'))
}

/// The checked lock of a repository's system packages, and the environment of it that operations run with.
/// A repository that neither declares `[system]` nor has a `pixi.lock` has none.
pub fn system_lock<'v>(vfs: &'v Sources<'_>, mount: &str) -> Result<Option<(String, &'v str)>> {
    let manifest = format!("{mount}tl.toml");
    let system = if vfs.contains(&manifest) { vfs.toml(&manifest)?.get("system") } else { None };
    let setting = |name| system.and_then(|s| s.get(name)).and_then(toml::Value::as_str);
    let lock = format!("{mount}{}", repo_path(setting("lockfile").unwrap_or("pixi.lock"))?);
    if system.is_none() && !vfs.contains(&lock) {
        return Ok(None);
    }
    let environment = setting("environment").unwrap_or(DEFAULT);
    validate_pixi_lock(vfs, &lock, environment)?;
    Ok(Some((lock, environment)))
}

/// Pixi installs an environment from a lock only together with the manifest beside it.
pub(crate) fn validate_pixi_lock(vfs: &Sources<'_>, file: &str, environment: &str) -> Result<()> {
    if !vfs.contains(file) {
        return Err(invalid(format!("{file}: missing system package lock")));
    }
    let manifest = format!("{}pixi.toml", parent(file));
    if !vfs.contains(&manifest) {
        return Err(invalid(format!("{file}: missing {manifest}, the manifest that it was made from")));
    }
    vfs.manifest(&manifest)?;
    if !vfs.pixilock(file)?.environments.contains(environment) {
        return Err(invalid(format!("{file}: missing environment {environment}")));
    }
    Ok(())
}

/// The lock without comments, blank lines and trailing spaces.
pub fn pixi_lock_canonical(vfs: &Sources<'_>, file: &str) -> Result<String> {
    Ok(vfs.pixilock(file)?.text.clone())
}

/// A list holds channels and indexes, but also requirements such as `libgcc >=13`, which are no paths.
fn list_scalar(file: &str, text: &str) -> Result<()> {
    let path = text.starts_with(['/', '~', '.', '@']) || text.split('/').any(|part| part == "..");
    if path && !remote(text) { contained(file, text) } else { Ok(()) }
}

#[derive(Default)]
struct Reader<'a> {
    /// The line an error is about.
    number: usize,
    sections: Set<&'a str>,
    section: &'a str,
    environments: Set<String>,
    environment_indent: Option<usize>,
    /// The indent of package items, and the line, column and fields of the current one.
    package_indent: Option<usize>,
    package: Option<(usize, usize, Map<&'a str, &'a str>)>,
    /// The kind and source of every package, and of those that an environment installs.
    pinned: Set<(&'a str, String)>,
    used: Set<(&'a str, String)>,
}

impl<'a> Reader<'a> {
    fn line(&mut self, file: &str, line: &Line<'a>) -> Result<()> {
        let (is_item, column, content) = item(line.text);
        let pair = split_key(content);
        let hidden = |s: &str| s.starts_with(['&', '*', '!', '?', '{', '[']) && !matches!(s, "{}" | "[]");
        if content.contains('\t')
            || content.starts_with("- ")
            || hidden(content)
            || pair.is_some_and(|(key, value)| key.contains('\\') || hidden(value))
            || (pair.is_none() && !is_item)
        {
            return Err(invalid("unsupported YAML"));
        }
        if file_url(content) {
            return Err(invalid("file: dependency outside the repository"));
        }
        let start = indent(line.text);
        if start == 0 && !is_item {
            let (key, value) = pair.unwrap();
            return self.start_section(key, value);
        }
        if self.section == "packages" {
            if is_item && self.package_indent.is_none_or(|indent| start <= indent) {
                self.finish_package()?;
                self.package_indent = Some(start);
                self.package = Some((line.number, column, Map::new()));
            }
            let Some((_, fields_at, fields)) = &mut self.package else {
                return Err(invalid("expected a package list"));
            };
            if let Some((key, value)) = pair
                && column == *fields_at
                && fields.insert(key, value).is_some()
            {
                return Err(invalid(format!("duplicate field {key}")));
            }
        }
        let Some((key, value)) = pair else { return list_scalar(file, &scalar(content)?) };
        if self.section == "environments"
            && !is_item
            && start <= *self.environment_indent.get_or_insert(start)
        {
            self.environments.insert(key.to_owned());
        }
        if matches!(key, "conda" | "pypi" | "url" | "path") && !value.is_empty() {
            let source = scalar(value)?;
            if !remote(&source) {
                contained(file, &source)?;
            }
            if matches!(key, "conda" | "pypi") && self.section == "environments" {
                self.used.insert((key, source.into_owned()));
            }
        }
        Ok(())
    }

    fn start_section(&mut self, key: &'a str, value: &str) -> Result<()> {
        self.finish_package()?;
        if !self.sections.insert(key) {
            return Err(invalid(format!("duplicate section {key}")));
        }
        self.section = key;
        match key {
            "version"
                if !value.bytes().all(|c| c.is_ascii_digit())
                    || value.parse::<u64>().ok().is_none_or(|n| n == 0) =>
            {
                return Err(invalid("expected positive lockfile version"));
            }
            "environments" if matches!(value, "" | "{}") => {}
            "packages" if matches!(value, "" | "[]") => {}
            "environments" | "packages" => return Err(invalid(format!("invalid {key} section"))),
            _ => {}
        }
        Ok(())
    }

    /// A remote package without a checksum could change under the same URL.
    fn finish_package(&mut self) -> Result<()> {
        let Some((number, _, fields)) = self.package.take() else { return Ok(()) };
        let next = std::mem::replace(&mut self.number, number);
        let field = |key| fields.get(key).copied().filter(|value| !value.is_empty()).map(scalar).transpose();
        let (conda, pypi, kind) = (field("conda")?, field("pypi")?, field("kind")?);
        let source = match kind.as_deref() {
            Some("conda") => field("url")?.or(field("path")?).map(|source| ("conda", source)),
            Some("pypi") => field("url")?.or(field("path")?).map(|source| ("pypi", source)),
            _ => conda.map(|source| ("conda", source)).or(pypi.map(|source| ("pypi", source))),
        };
        let (kind, source) = source.ok_or_else(|| invalid("package without a conda or pypi source"))?;
        if remote(&source) {
            let sums = [(field("sha256")?, 64), (field("md5")?, 32)];
            let hex = |s: &str, len| s.len() == len && s.bytes().all(|c| c.is_ascii_hexdigit());
            let git_pinned = kind == "pypi"
                && source.starts_with("git+")
                && source.rsplit_once('#').is_some_and(|(_, rev)| hex(rev, 40));
            let has_sum = sums.iter().any(|(sum, _)| sum.is_some());
            if (!has_sum && !git_pinned)
                || sums.iter().any(|(sum, len)| sum.as_deref().is_some_and(|sum| !hex(sum, *len)))
            {
                return Err(invalid(format!(
                    "{kind} package {} requires a pinned sha256 or md5",
                    basename(&source)
                )));
            }
        }
        self.pinned.insert((kind, source.into_owned()));
        self.number = next;
        Ok(())
    }
}
