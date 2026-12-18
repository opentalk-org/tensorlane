use super::{Repo, Result, Signature, basename, invalid, parent, paths::resolve, root, rstypes};
use quote::ToTokens;
use syn::{
    Expr, Lit, LitStr, Meta,
    parse::ParseStream,
    visit::{self, Visit},
};

pub(super) fn inspect(repo: &mut Repo<'_>, file: &str, symbol: &str) -> Result<Signature> {
    let lock = repo.root_lock(file, "rust", "Cargo.lock")?;
    if repo.vfs.contains(&lock) {
        repo.manifest(&lock)?;
    }
    let ast = source(repo, file)?;
    let mut dir = parent(file);
    loop {
        if repo.vfs.contains(&format!("{dir}Cargo.toml")) {
            crate_files(repo, dir)?;
            break;
        }
        if dir == root(file) {
            break;
        }
        dir = parent(dir.trim_end_matches('/'));
    }
    rstypes::signature(ast, symbol).map_err(|e| e.context(file))
}

fn crate_files(repo: &mut Repo<'_>, dir: &str) -> Result<()> {
    let manifest = format!("{dir}Cargo.toml");
    if !repo.seen.insert(manifest.clone()) {
        return Ok(());
    }
    let cargo = repo.manifest(&manifest)?;
    dependencies(repo, &manifest, cargo)?;
    let lock = format!("{dir}Cargo.lock");
    if repo.vfs.contains(&lock) {
        repo.manifest(&lock)?;
    }
    for path in repo.vfs.paths() {
        if path.starts_with(dir)
            && root(path) == root(dir)
            && path.ends_with(".rs")
            && !repo.seen.contains(path)
        {
            source(repo, path)?;
        }
    }
    Ok(())
}

fn dependencies(repo: &mut Repo<'_>, manifest: &str, value: &toml::Value) -> Result<()> {
    if let Some(items) = value.as_array() {
        for item in items {
            dependencies(repo, manifest, item)?;
        }
    }
    if let Some(table) = value.as_table() {
        for (key, val) in table {
            if matches!(key.as_str(), "path" | "build")
                && let Some(path) = val.as_str()
            {
                let mut child = resolve(manifest, path)?;
                if key == "build" || child.ends_with(".rs") {
                    source(repo, &child)?;
                } else {
                    if !child.is_empty() && !child.ends_with('/') {
                        child.push('/');
                    }
                    crate_files(repo, &child)?;
                }
            } else {
                dependencies(repo, manifest, val)?;
            }
        }
    }
    Ok(())
}

pub(super) fn source<'v>(repo: &mut Repo<'v>, file: &str) -> Result<&'v syn::File> {
    let ast = repo.vfs.rust(file)?;
    if repo.seen.insert(file.into()) {
        if basename(file) == "types.rs" {
            rstypes::records(repo, ast)?;
        }
        repo.record(file, ast.to_token_stream().to_string());
        let mut scan = Scan::default();
        scan.visit_file(ast);
        if let Some(error) = scan.error {
            return Err(invalid(format!("{file}: {error}")));
        }
        for (path, code) in scan.files {
            let child = resolve(file, &path)?;
            if code {
                source(repo, &child)?;
            } else {
                repo.record(&child, repo.vfs.bytes(&child)?);
            }
        }
        for module in scan.modules {
            let dir = if matches!(basename(file), "lib.rs" | "main.rs" | "mod.rs" | "build.rs")
                || cargo_target(repo, file)
            {
                parent(file).to_owned()
            } else {
                format!("{}/", file.trim_end_matches(".rs"))
            };
            let child = [format!("{dir}{module}.rs"), format!("{dir}{module}/mod.rs")]
                .into_iter()
                .find(|f| repo.vfs.contains(f))
                .ok_or_else(|| invalid(format!("{file}: missing Rust module {module}")))?;
            source(repo, &child)?;
        }
    }
    Ok(ast)
}

// Cargo treats each direct child of these directories as a separate crate.
fn cargo_target(repo: &Repo<'_>, file: &str) -> bool {
    let dir = parent(file);
    ["tests/", "benches/", "examples/", "src/bin/"].iter().any(|suffix| {
        dir.strip_suffix(suffix).is_some_and(|base| repo.vfs.contains(&format!("{base}Cargo.toml")))
    })
}

#[derive(Default)]
struct Scan {
    files: Vec<(String, bool)>,
    modules: Vec<String>,
    error: Option<&'static str>,
}

// syn treats macro bodies as opaque token trees. Walk those trees as well so
// an include inside format! or a cfg_attr path still goes through the VFS.
impl Scan {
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
                    if input.peek2(syn::Token![!])
                        && matches!(name.to_string().as_str(), "include" | "include_bytes" | "include_str")
                    {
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

impl<'ast> Visit<'ast> for Scan {
    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        let Some(name) = mac.path.segments.last() else {
            return;
        };
        let ident = name.ident.to_string();
        if matches!(ident.as_str(), "include" | "include_bytes" | "include_str") {
            match mac.parse_body::<LitStr>() {
                Ok(lit) => self.files.push((lit.value(), ident == "include")),
                Err(_) => self.error = Some("include! paths must be literal repository paths"),
            }
        } else if mac.parse_body_with(|input: ParseStream<'_>| self.nested(input, false)).is_err() {
            self.error = Some("unresolved path in Rust macro");
        }
        visit::visit_macro(self, mac);
    }
    fn visit_item_mod(&mut self, item: &'ast syn::ItemMod) {
        if item.content.is_none() && !item.attrs.iter().any(|a| a.path().is_ident("path")) {
            self.modules.push(item.ident.to_string());
        }
        visit::visit_item_mod(self, item);
    }
    fn visit_attribute(&mut self, attr: &'ast syn::Attribute) {
        if attr.path().is_ident("cfg_attr")
            && attr.parse_args_with(|input: ParseStream<'_>| self.nested(input, true)).is_err()
        {
            self.error = Some("unresolved cfg_attr path");
        }
        if attr.path().is_ident("path") {
            if let Meta::NameValue(meta) = &attr.meta
                && let Expr::Lit(literal) = &meta.value
                && let Lit::Str(lit) = &literal.lit
            {
                self.files.push((lit.value(), true));
            } else {
                self.error = Some("Rust #[path] must use a literal");
            }
        }
        visit::visit_attribute(self, attr);
    }
}
