//! Preserve both Rust's logical module path and the directory used for loading
//! its children. An inline module changes the latter without loading a file.
use super::{Expr, Item, Lit, Map, Meta, Result, Set, Sources, invalid, parent, resolve};
use syn::{Attribute, ItemMod, ext::IdentExt};

pub(super) fn literal_path(attr: &Attribute) -> Option<String> {
    let Meta::NameValue(meta) = &attr.meta else { return None };
    let Expr::Lit(literal) = &meta.value else { return None };
    let Lit::Str(lit) = &literal.lit else { return None };
    Some(lit.value())
}

#[derive(Clone)]
pub(super) struct Location {
    pub file: String,
    directory: String,
    fallback: Option<String>,
}

impl Location {
    pub fn root(file: &str) -> Self {
        Self { file: file.into(), directory: parent(file).into(), fallback: None }
    }

    pub fn nested(file: &str) -> Self {
        Self { directory: format!("{}/", file.trim_end_matches(".rs")), ..Self::root(file) }
    }

    pub fn standalone(file: &str) -> Self {
        Self { fallback: Some(Self::nested(file).directory), ..Self::root(file) }
    }

    fn explicit(&self, module: &ItemMod) -> Result<Option<String>> {
        let mut paths = module.attrs.iter().filter(|a| a.path().is_ident("path"));
        let Some(attr) = paths.next() else { return Ok(None) };
        if paths.next().is_some() {
            return Err(invalid(format!("{}: duplicate #[path]", self.file)));
        }
        let path = literal_path(attr)
            .ok_or_else(|| invalid(format!("{}: expected a literal #[path]", self.file)))?;
        resolve(&self.file, &path).map(Some)
    }

    pub fn inline(&self, module: &ItemMod) -> Result<Self> {
        let name = module.ident.unraw();
        let mut base = self.explicit(module)?.unwrap_or_else(|| format!("{}{name}", self.directory));
        if !base.is_empty() && !base.ends_with('/') {
            base.push('/');
        }
        base.push_str("mod.rs");
        Ok(Self::root(&base))
    }

    pub fn external(&self, vfs: &Sources<'_>, module: &ItemMod) -> Result<Self> {
        if let Some(path) = self.explicit(module)? {
            return Ok(Self::root(&path));
        }
        let name = module.ident.unraw();
        for dir in std::iter::once(&self.directory).chain(self.fallback.as_ref()) {
            let path = format!("{dir}{name}.rs");
            let index = format!("{dir}{name}/mod.rs");
            if vfs.contains(&path) {
                if vfs.contains(&index) {
                    return Err(invalid(format!("{}: ambiguous Rust module {name}", self.file)));
                }
                return Ok(Self::nested(&path));
            }
            if vfs.contains(&index) {
                return Ok(Self::root(&index));
            }
        }
        Err(invalid(format!("{}: missing Rust module {name}", self.file)))
    }

    pub fn items<'v>(&self, vfs: &'v Sources<'v>, module: &'v ItemMod) -> Result<&'v [Item]> {
        if let Some((_, body)) = &module.content {
            return Ok(body);
        }
        Ok(&vfs.rust(&self.external(vfs, module)?.file)?.items)
    }
}

pub(in super::super) fn symbol_offset(ast: &syn::File, text: &str, name: &str) -> Option<usize> {
    let (index, spelling) = ast.items.iter().enumerate().find_map(|(i, item)| match item {
        Item::Fn(f) if f.sig.ident.unraw() == name => Some((i, f.sig.ident.to_string())),
        _ => None,
    })?;
    // Rust declarations have parameters, generics or an intervening comment.
    // Include r# in the search but select just the logical name in the editor.
    let mut ends = text
        .match_indices(&spelling)
        .filter_map(|(at, token)| {
            if text[..at].ends_with(|c: char| c.is_alphanumeric() || c == '_') {
                return None;
            }
            let end = at + token.len();
            text[end..].trim_start().starts_with(['(', '<', '/']).then_some(end)
        })
        .peekable();
    let first = ends.next()?;
    if ends.peek().is_none() {
        return Some(first - name.len());
    }
    // syn's default spans have no byte offsets. For ambiguous spellings tag
    // all candidates in one parse. The same top-level item identifies the
    // declaration even in the presence of nested functions, macros and strings.
    let mut tagged = String::with_capacity(text.len());
    let mut start = 0;
    for end in std::iter::once(first).chain(ends) {
        tagged.push_str(&text[start..end]);
        tagged.push('_');
        tagged.push_str(&end.to_string());
        start = end;
    }
    tagged.push_str(&text[start..]);
    let parsed = syn::parse_file(&tagged).ok()?;
    let Item::Fn(f) = parsed.items.get(index)? else { return None };
    f.sig.ident.to_string().rsplit_once('_')?.1.parse::<usize>().ok()?.checked_sub(name.len())
}

/// The root types module is the output of generation, so resolving it would
/// require the file to exist before the first generation. A child module named
/// types is a separate, ordinary module and must still participate.
pub(crate) fn modules<'v>(vfs: &'v Sources<'v>, entry: &str) -> Result<Map<String, &'v [Item]>> {
    let mut result = Map::new();
    let mut active = Set::new();
    let mut ancestors = Vec::new();
    let root = vfs.rust(entry)?.items.as_slice();
    let mut pending = vec![(String::new(), Location::root(entry), root, 0, true)];
    while let Some((prefix, here, items, depth, external)) = pending.pop() {
        // The same source can have several names, but cannot include itself.
        while ancestors.len() > depth {
            active.remove(&ancestors.pop().unwrap());
        }
        if external {
            if !active.insert(here.file.clone()) {
                return Err(invalid(format!("{}: cyclic Rust module {prefix}", here.file)));
            }
            ancestors.push(here.file.clone());
        }
        for item in items {
            let Item::Mod(module) = item else { continue };
            let name = module.ident.unraw().to_string();
            if prefix.is_empty() && name == "types" {
                continue;
            }
            let key = if prefix.is_empty() { name } else { format!("{prefix}::{name}") };
            let depth = ancestors.len();
            if let Some((_, body)) = &module.content {
                pending.push((key, here.inline(module)?, body, depth, false));
            } else {
                let child = here.external(vfs, module)?;
                let body = &vfs.rust(&child.file)?.items;
                pending.push((key, child, body, depth, true));
            }
        }
        if result.insert(prefix.clone(), items).is_some() {
            return Err(invalid(format!("duplicate Rust module {prefix}")));
        }
    }
    Ok(result)
}
