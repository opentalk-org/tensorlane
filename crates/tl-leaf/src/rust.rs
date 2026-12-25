mod worker;
pub use worker::rust_worker;
mod cargo;
mod dev;
mod modules;
mod prune;
mod targets;
use modules::Location;
pub(crate) use modules::modules;
pub(super) use modules::symbol_offset;

use super::{
    Map, Repo, Result, Set, Signature, Sources, basename, invalid, parent, paths::resolve, root, rstypes,
};
use quote::ToTokens;
use syn::{
    Expr, Item, Lit, LitStr, Meta,
    ext::IdentExt,
    parse::ParseStream,
    visit::{self, Visit},
};

pub(super) fn inspect(repo: &mut Repo<'_>, file: &str, symbol: &str) -> Result<Signature> {
    let (ast, opaque) = scan_target(repo, file)?;
    if let Some(dir) = crate_dir(repo, file)? {
        cargo::inspect(repo, dir, file, opaque)?;
    } else {
        let lock = repo.root_lock(file, "rust", "Cargo.lock")?;
        if repo.vfs.contains(&lock) {
            repo.manifest(&lock)?;
        }
    }
    rstypes::signature(repo, file, ast, symbol).map(|(signature, _)| signature).map_err(|e| e.context(file))
}

// As in Cargo, the nearest manifest owns a file. A virtual workspace manifest
// has no targets, so a file beside it remains a standalone operation.
fn crate_dir<'a>(repo: &Repo<'_>, file: &'a str) -> Result<Option<&'a str>> {
    let mut dir = parent(file);
    loop {
        let manifest = format!("{dir}Cargo.toml");
        if repo.vfs.contains(&manifest) {
            return Ok(repo.vfs.toml(&manifest)?.get("package").is_some().then_some(dir));
        }
        if dir == root(file) {
            return Ok(None);
        }
        dir = parent(dir.trim_end_matches('/'));
    }
}

// The workspace pass checks sources and reads all dependencies, but discards
// their hashes. Only inspection of a callable needs normalized Rust tokens.
pub(super) fn validate(repo: &mut Repo<'_>, file: &str) -> Result<()> {
    scan::<false>(repo, file).map(|_| ())
}

fn source<'v>(repo: &mut Repo<'v>, file: &str) -> Result<&'v syn::File> {
    Ok(scan::<true>(repo, file)?.0)
}

// Macro expansion can introduce module declarations invisible to syn. Tell
// Cargo traversal when the statically visited files alone are insufficient.
fn scan_target<'v>(repo: &mut Repo<'v>, file: &str) -> Result<(&'v syn::File, bool)> {
    scan::<true>(repo, file)
}

fn scan<'v, const HASH: bool>(repo: &mut Repo<'v>, file: &str) -> Result<(&'v syn::File, bool)> {
    let entry = repo.vfs.rust(file)?;
    if repo.seen.contains(file) {
        return Ok((entry, true));
    }
    let mut opaque = false;
    // A previous standalone scan of a child does not account for imports
    // of its parent. Visit each file once per root, hashing its bytes once.
    let mut pending = vec![(location(repo, file, true)?, 0)];
    let mut visited = Set::new();
    let mut parents = Vec::new();
    while let Some((here, depth)) = pending.pop() {
        let path = &here.file;
        if !visited.insert(path.clone()) {
            continue;
        }
        let file = path.as_str();
        let ast = repo.vfs.rust(file)?;
        if repo.seen.insert(path.clone()) {
            if basename(file) == "types.rs" {
                rstypes::records(repo, file, ast)?;
            }
            if HASH {
                repo.record(file, prune::normalize_file(ast).to_token_stream().to_string());
            }
        }
        parents.truncate(depth);
        let mut scan = Scan {
            vfs: repo.vfs,
            here: here.clone(),
            imports: Imports::new(&ast.items),
            parents,
            files: Vec::new(),
            modules: Vec::new(),
            opaque: false,
            error: None,
            root_file: depth == 0,
        };
        // A module may re-export a standard include under a different name.
        // Consult only declared children and their cached syntax.
        // Generated root `mod types;` may be absent before codegen runs.
        for item in &ast.items {
            let Item::Mod(module) = item else { continue };
            if prune::is_cfg_test(&module.attrs) {
                continue;
            }
            let name = module.ident.unraw().to_string();
            if depth == 0 && name == "types" && module.content.is_none() {
                continue;
            }
            let items = here.items(repo.vfs, module)?;
            for (alias, target) in Imports::new(items).names {
                scan.imports.names.insert(format!("{name}::{alias}"), target);
            }
        }
        scan.visit_file(ast);
        opaque |= scan.opaque;
        if let Some(error) = scan.error {
            return Err(invalid(format!("{file}: {error}")));
        }
        parents = scan.parents;
        parents.push(scan.imports);
        for (path, code) in scan.files {
            let child = resolve(file, &path)?;
            if code {
                pending.push((location(repo, &child, false)?, depth + 1));
            } else {
                // A file can be both code and literal data. Keep exact bytes
                // separate from normalized syntax. NUL is never a repo path.
                repo.record(&format!("{child}\0literal"), repo.vfs.bytes(&child)?);
            }
        }
        for module in scan.modules {
            pending.push((module?, depth + 1));
        }
    }
    Ok((entry, opaque))
}

#[derive(Clone, Default)]
struct Imports {
    names: Map<String, String>,
    globs: Vec<String>,
}

impl Imports {
    fn new(items: &[Item]) -> Self {
        let mut imports = Self::default();
        for item in items {
            if let Item::Use(u) = item {
                imports.add(u);
            }
        }
        imports
    }

    fn add(&mut self, u: &syn::ItemUse) {
        rstypes::use_tree(&u.tree, "", &mut self.names, &mut self.globs);
    }
}

pub(super) fn module_items<'v>(
    repo: &Repo<'v>,
    file: &str,
    module: &'v syn::ItemMod,
    root: bool,
) -> Result<&'v [Item]> {
    location(repo, file, root)?.items(repo.vfs, module)
}

fn location(repo: &Repo<'_>, file: &str, root: bool) -> Result<Location> {
    if matches!(basename(file), "lib.rs" | "main.rs" | "mod.rs" | "build.rs")
        || cargo_target(repo, file)
        || root && cargo::explicit_target(repo, file)?
    {
        return Ok(Location::root(file));
    }
    // A standalone operation is itself a crate root. A nested source
    // visited independently can also have children below its own stem.
    if root && crate_dir(repo, file)?.is_none() {
        return Ok(Location::standalone(file));
    }
    Ok(Location::nested(file))
}

// Cargo treats each direct child of these directories as a separate crate.
fn cargo_target(repo: &Repo<'_>, file: &str) -> bool {
    let dir = parent(file);
    ["tests/", "benches/", "examples/", "src/bin/"].iter().any(|suffix| {
        dir.strip_suffix(suffix).is_some_and(|base| repo.vfs.contains(&format!("{base}Cargo.toml")))
    })
}

struct Scan<'v> {
    vfs: &'v Sources<'v>,
    here: Location,
    imports: Imports,
    parents: Vec<Imports>,
    files: Vec<(String, bool)>,
    modules: Vec<Result<Location>>,
    opaque: bool,
    error: Option<&'static str>,
    root_file: bool,
}

// syn treats macro bodies as opaque token trees. Walk those trees as well so
// an include inside format! or a cfg_attr path still goes through the VFS.
impl Scan<'_> {
    // Blocks inherit the enclosing module's imports. A child module can
    // only address its ancestors through an explicit crate or super path.
    fn scope<'a>(&self, mut path: &'a str) -> Option<(&Imports, &'a str)> {
        let mut depth = self.parents.len();
        if let Some(rest) = path.strip_prefix("crate::") {
            depth = 0;
            path = rest;
        }
        while let Some(rest) = path.strip_prefix("super::") {
            depth = depth.checked_sub(1)?;
            path = rest;
        }
        Some((self.parents.get(depth).unwrap_or(&self.imports), path.strip_prefix("self::").unwrap_or(path)))
    }

    fn alias(&self, path: &str) -> Option<&str> {
        let (scope, key) = self.scope(path)?;
        if let Some(target) = scope.names.get(key) {
            return Some(target);
        }
        if let Some((module, name)) = key.split_once("::") {
            return self.member(scope.names.get(module)?, name);
        }
        scope.globs.iter().find_map(|glob| self.member(glob, key))
    }

    fn member<'a>(&'a self, mut module: &'a str, name: &str) -> Option<&'a str> {
        for _ in 0..=self.imports.names.len() {
            let (owner, prefix) = self.scope(module)?;
            if let Some(target) = owner.names.get(&format!("{prefix}::{name}")) {
                return Some(target);
            }
            module = owner.names.get(prefix)?;
        }
        None
    }

    fn include(&self, path: &syn::Path) -> Option<bool> {
        let name = path.segments.iter().map(|s| s.ident.unraw().to_string()).collect::<Vec<_>>().join("::");
        let mut current = name.as_str();
        let aliases = self.imports.names.len() + self.parents.iter().map(|p| p.names.len()).sum::<usize>();
        for _ in 0..=aliases {
            match current.rsplit("::").next()? {
                "include" => return Some(true),
                "include_bytes" | "include_str" => return Some(false),
                _ => (),
            }
            current = self.alias(current)?;
        }
        None
    }

    fn nested(&mut self, input: ParseStream<'_>, attr: bool) -> syn::Result<()> {
        while !input.is_empty() {
            let group;
            if input.peek(syn::token::Paren) {
                syn::parenthesized!(group in input);
            } else if input.peek(syn::token::Brace) {
                syn::braced!(group in input);
            } else if input.peek(syn::token::Bracket) {
                syn::bracketed!(group in input);
            } else {
                if input.peek(syn::Ident) {
                    let name = input.fork().parse::<syn::Ident>()?;
                    if (input.peek2(syn::Token![!]) || input.peek2(syn::Token![::]))
                        && input.fork().parse::<syn::Macro>().is_ok()
                    {
                        // Every macro counts here as it does outside.
                        self.visit_macro(&input.parse::<syn::Macro>()?);
                        continue;
                    }
                    if attr && name == "path" && input.peek2(syn::Token![=]) {
                        input.parse::<syn::Ident>()?;
                        input.parse::<syn::Token![=]>()?;
                        let lit = input.parse::<LitStr>()?;
                        self.files.push((lit.value(), true));
                        continue;
                    }
                }
                input.step(|c| {
                    c.token_tree().map(|(_, next)| ((), next)).ok_or_else(|| c.error("expected a token"))
                })?;
                continue;
            }
            self.nested(&group, attr)?;
        }
        Ok(())
    }
}

impl<'ast> Visit<'ast> for Scan<'_> {
    fn visit_block(&mut self, block: &'ast syn::Block) {
        let mut outer = None;
        for stmt in &block.stmts {
            if let syn::Stmt::Item(Item::Use(u)) = stmt {
                outer.get_or_insert_with(|| self.imports.clone());
                self.imports.add(u);
            }
        }
        visit::visit_block(self, block);
        if let Some(names) = outer {
            self.imports = names;
        }
    }

    fn visit_item(&mut self, item: &'ast Item) {
        if prune::is_cfg_test_item(item) {
            return;
        }
        visit::visit_item(self, item);
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        if let Some(code) = self.include(&mac.path) {
            match mac.parse_body_with(|input: ParseStream<'_>| {
                let path = input.parse::<LitStr>()?;
                input.parse::<Option<syn::Token![,]>>()?;
                Ok(path)
            }) {
                Ok(lit) => self.files.push((lit.value(), code)),
                Err(_) => self.error = Some("include! paths must be literal repository paths"),
            }
        } else {
            self.opaque |= !prune::is_standard_macro(&mac.path) || prune::reads_metadata(mac);
            if mac.parse_body_with(|input: ParseStream<'_>| self.nested(input, false)).is_err() {
                self.error = Some("unresolved path in Rust macro");
            }
        }
        visit::visit_macro(self, mac);
    }
    fn visit_item_mod(&mut self, item: &'ast syn::ItemMod) {
        // The module location handles #[path] relative to its declaring scope.
        // Other attributes can still contain nested include macros.
        for attr in &item.attrs {
            if !attr.path().is_ident("path") {
                self.visit_attribute(attr);
            }
        }
        let Some((_, items)) = &item.content else {
            let resolved = self.here.external(self.vfs, item);
            let is_missing_root_types = self.root_file
                && self.parents.is_empty()
                && item.ident.unraw() == "types"
                && !item.attrs.iter().any(|a| a.path().is_ident("path"))
                && matches!(&resolved, Err(e) if e.to_string().contains("missing Rust module types"));
            if !is_missing_root_types {
                self.modules.push(resolved);
            }
            return;
        };
        let here = match self.here.inline(item) {
            Ok(child) => std::mem::replace(&mut self.here, child),
            Err(e) => return self.modules.push(Err(e)),
        };
        self.parents.push(std::mem::replace(&mut self.imports, Imports::new(items)));
        for child in items {
            self.visit_item(child);
        }
        self.imports = self.parents.pop().expect("entering a module saves its parent");
        self.here = here;
    }
    fn visit_attribute(&mut self, attr: &'ast syn::Attribute) {
        // The code behind a derive can read the environment as well.
        self.opaque |= !prune::is_standard_attr(attr.path()) || prune::custom_derive(attr);
        if attr.path().is_ident("cfg_attr")
            && attr.parse_args_with(|input: ParseStream<'_>| self.nested(input, true)).is_err()
        {
            self.error = Some("unresolved cfg_attr path");
        }
        if attr.path().is_ident("path") {
            if let Some(path) = modules::literal_path(attr) {
                self.files.push((path, true));
            } else {
                self.error = Some("Rust #[path] must use a literal");
            }
        }
        visit::visit_attribute(self, attr);
    }
}
