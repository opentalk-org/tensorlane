//! Resolve names over the supplied syntax trees. No Cargo or rustc invocation.
use super::{Item, Map, Repo, Result, TypeSpec, Visibility, use_tree};
use crate::rust;
use syn::ext::IdentExt;
use tl_core::Set;

type Names = Map<String, String>;

/// Follow exact re-exports and leading module aliases. A path rooted with
/// `::` belongs to the extern prelude, independent of local module names.
pub(crate) fn expand(names: &Names, mut path: String) -> Option<String> {
    let mut seen = Set::new();
    while !path.starts_with("::") {
        let key = if names.contains_key(&path) {
            path.as_str()
        } else if let Some((head, _)) = path.split_once("::") {
            head
        } else {
            break;
        };
        let Some(target) = names.get(key) else { break };
        if target == key {
            break;
        }
        if !seen.insert(key.to_owned()) {
            return None;
        }
        path = format!("{target}{}", &path[key.len()..]);
    }
    Some(path)
}

fn visible_to_parent(vis: &Visibility) -> bool {
    match vis {
        Visibility::Public(_) => true,
        Visibility::Restricted(r) => r.path.is_ident("super") || r.path.is_ident("crate"),
        Visibility::Inherited => false,
    }
}

pub(crate) fn imports<'a>(
    items: impl IntoIterator<Item = &'a Item>,
    public_only: bool,
) -> (Names, Vec<String>) {
    let mut names = Map::new();
    let mut globs = Vec::new();
    for item in items {
        let local = match item {
            Item::Use(u) => {
                if public_only && !visible_to_parent(&u.vis) {
                    continue;
                }
                let prefix = if u.leading_colon.is_some() { "::" } else { "" };
                use_tree(&u.tree, prefix, &mut names, &mut globs);
                continue;
            }
            _ if public_only => continue,
            Item::Type(t) => &t.ident,
            Item::Struct(t) => &t.ident,
            Item::Union(t) => &t.ident,
            Item::Enum(t) => &t.ident,
            Item::Trait(t) => &t.ident,
            Item::Mod(t) => &t.ident,
            _ => continue,
        };
        let name = local.unraw().to_string();
        names.insert(name.clone(), format!("self::{name}"));
    }
    (names, globs)
}

fn generated_types<'v>(repo: &Repo<'v>, file: &str, ast: &'v syn::File) -> Result<Set<String>> {
    let mut types = Set::new();
    for item in &ast.items {
        if let Item::Mod(m) = item
            && m.ident == "types"
            && m.content.is_none()
        {
            for member in rust::module_items(repo, file, m, true)? {
                let name = match member {
                    Item::Struct(t) if visible_to_parent(&t.vis) => &t.ident,
                    Item::Enum(t) if visible_to_parent(&t.vis) => &t.ident,
                    _ => continue,
                };
                types.insert(name.unraw().to_string());
            }
        }
    }
    Ok(types)
}

// Keep names introduced by a glob separate. A local item or explicit
// import shadows a glob even when the local item itself is private.
fn wildcard(names: &Names, modules: Vec<String>, types: &Set<String>, depth: usize) -> Names {
    let mut implicit = Names::new();
    for module in modules {
        let Some(path) = expand(names, module) else { continue };
        if generated_module(&path, depth) {
            for name in types {
                implicit.entry(name.clone()).or_insert_with(|| format!("crate::types::{name}"));
            }
            continue;
        }
        let exports: &[&str] = match path.trim_start_matches("::") {
            "rs_worker" => &["Blob", "Record", "Tensor", "Timestamp", "f16"],
            "chrono" | "chrono::prelude" | "rs_worker::chrono" | "rs_worker::chrono::prelude" => {
                &["DateTime", "Utc"]
            }
            _ => {
                let prefix = format!("{path}::");
                for (key, value) in names.range(prefix.clone()..) {
                    let Some(name) = key.strip_prefix(&prefix) else { break };
                    implicit.entry(name.to_owned()).or_insert_with(|| value.clone());
                }
                continue;
            }
        };
        for &name in exports {
            implicit.entry(name.into()).or_insert_with(|| format!("{path}::{name}"));
        }
    }
    implicit
}

pub(crate) fn generated_module(path: &str, depth: usize) -> bool {
    path == "crate::types"
        || depth == 0 && matches!(path, "types" | "self::types")
        || depth == 1 && path == "super::types"
}

pub(crate) fn globs(names: &mut Names, modules: Vec<String>, types: &Set<String>, depth: usize) {
    for (name, path) in wildcard(names, modules, types, depth) {
        names.entry(name).or_insert(path);
    }
}

type Exports = Map<String, Names>;

fn bindings(path: &str, items: &[Item], exports: &Exports) -> (Names, Vec<String>) {
    let (mut names, stars) = imports(items, false);
    // Resolve only direct children and explicit paths into siblings.
    // Looking through every module here would multiply the size of the
    // crate by the number of scopes, even for disjoint branches.
    let parent = path.rsplit_once("::").map_or("", |(parent, _)| parent);
    let mut imports = Names::new();
    for item in items {
        if let Item::Mod(m) = item {
            let prefix = m.ident.unraw().to_string();
            let module = if path.is_empty() { prefix.clone() } else { format!("{path}::{prefix}") };
            imports.insert(format!("self::{prefix}"), module.clone());
            if path.is_empty() {
                imports.insert(format!("crate::{prefix}"), module);
            }
        }
    }
    for target in names.values().chain(&stars) {
        let Some((origin, tail)) = target.split_once("::") else { continue };
        let prefix = tail.split("::").next().unwrap();
        let module = match origin {
            "crate" => prefix.to_owned(),
            "super" if !path.is_empty() && parent.is_empty() => prefix.to_owned(),
            "super" if !parent.is_empty() => format!("{parent}::{prefix}"),
            _ => continue,
        };
        imports.insert(format!("{origin}::{prefix}"), module);
    }
    for (prefix, module) in imports {
        if let Some(members) = exports.get(&module) {
            for (alias, value) in members {
                names.insert(format!("{prefix}::{alias}"), value.clone());
            }
        }
    }
    (names, stars)
}

fn exported(path: &str, items: &[Item], exports: &Exports, types: &Set<String>) -> Names {
    let depth = path.split("::").count();
    let (mut locals, local_star) = bindings(path, items, exports);
    let (mut explicit, stars) = imports(items, true);
    let implicit = wildcard(&locals, stars, types, depth);
    explicit.extend(implicit.into_iter().filter(|(k, _)| !locals.contains_key(k)));
    globs(&mut locals, local_star, types, depth);
    let mut public = Names::new();
    for item in items {
        match item {
            Item::Mod(m) if visible_to_parent(&m.vis) => {
                let name = m.ident.unraw();
                if let Some(child) = exports.get(&format!("{path}::{name}")) {
                    for (member, value) in child {
                        public.insert(format!("{name}::{member}"), value.clone());
                    }
                }
            }
            Item::Type(t) if visible_to_parent(&t.vis) && t.generics.params.is_empty() => {
                if let Some(name) = super::simple(&t.ty, &locals)
                    && name.starts_with("types::")
                {
                    public.insert(t.ident.unraw().to_string(), format!("crate::{name}"));
                }
            }
            _ => {}
        }
    }
    for (alias, path) in explicit {
        let Some(mut path) = expand(&locals, path) else { continue };
        if path.starts_with("self::") {
            continue;
        }
        if depth == 1 && path.starts_with("super::types::") {
            path.replace_range(..5, "crate");
        }
        if !path.starts_with("::") && !path.starts_with("crate::") && !path.starts_with("super::") {
            path.insert_str(0, "::");
        }
        public.insert(alias, path);
    }
    public
}

// A re-export can cross sibling modules in either source order. Each pass
// can traverse one more module. Cycles cannot supply an additional origin.
fn exports(modules: &Map<String, &[Item]>, types: &Set<String>) -> Exports {
    let mut visible = Exports::new();
    for _ in 1..modules.len() {
        let mut changed = false;
        for (path, items) in modules.iter().rev() {
            if path.is_empty() {
                continue;
            }
            let next = exported(path, items, &visible, types);
            if visible.get(path) != Some(&next) {
                visible.insert(path.clone(), next);
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    visible
}

pub(super) fn names<'v>(repo: &Repo<'v>, file: &str, ast: &'v syn::File) -> Result<Names> {
    let types = generated_types(repo, file, ast)?;
    let modules = rust::modules(repo.vfs, file)?;
    let (mut names, stars) = bindings("", &ast.items, &exports(&modules, &types));
    globs(&mut names, stars, &types, 0);
    Ok(names)
}

// Generation and checking resolve the same imports. The former sees
// proposed declarations, the latter sees the actual module in the snapshot.
pub(crate) fn for_generation(
    vfs: &crate::Sources<'_>,
    file: &str,
    types: &Set<String>,
    mut visit: impl FnMut(&[Item], Names, usize),
) -> Result<()> {
    let modules = rust::modules(vfs, file)?;
    let visible = exports(&modules, types);
    for (path, items) in modules {
        let depth = if path.is_empty() { 0 } else { path.split("::").count() };
        let (mut names, stars) = bindings(&path, items, &visible);
        globs(&mut names, stars, types, depth);
        visit(items, names, depth);
    }
    Ok(())
}

pub(super) struct Scope {
    pub names: Names,
    pub aliases: Map<String, TypeSpec>,
}

impl Scope {
    pub fn new(names: Names, ast: &syn::File) -> Self {
        let mut scope = Self { names, aliases: Map::new() };
        // Only concrete aliases of supported nominal types carry a worker
        // contract. A scalar alias cannot stand in for a generated record.
        let mut pending = ast
            .items
            .iter()
            .filter_map(|i| match i {
                Item::Type(t) if t.generics.params.is_empty() => Some(t),
                _ => None,
            })
            .collect::<Vec<_>>();
        while !pending.is_empty() {
            let count = pending.len();
            pending.retain(|declaration| {
                let Ok(ty) = super::ty(&declaration.ty, &scope) else { return true };
                if matches!(
                    ty.non_nullable(),
                    TypeSpec::Blob | TypeSpec::Timestamp | TypeSpec::Tensor(_) | TypeSpec::Named(_)
                ) {
                    scope.aliases.insert(declaration.ident.unraw().to_string(), ty);
                }
                false
            });
            if pending.len() == count {
                break;
            }
        }
        scope
    }
}
