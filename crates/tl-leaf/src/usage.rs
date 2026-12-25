//! Select the declarations reached by this crate before emitting types.rs.
use crate::{Sources, rust_scope};
use syn::{Item, ext::IdentExt, visit::Visit};
use tl_core::{Map, Result, Set};

pub fn rust_records(
    vfs: &Sources<'_>,
    entries: &Set<String>,
    declarations: &Set<String>,
) -> Result<Set<String>> {
    let mut selected = Set::new();
    for file in entries {
        rust_scope::for_generation(vfs, file, declarations, |items, imports, depth| {
            let mut usage = Usage { selected: &mut selected, imports, declarations, depth };
            for item in items {
                usage.visit_item(item);
            }
        })?;
    }
    Ok(selected)
}

struct Usage<'a> {
    depth: usize,
    selected: &'a mut Set<String>,
    imports: Map<String, String>,
    declarations: &'a Set<String>,
}

impl Usage<'_> {
    fn select(&mut self, path: String) {
        let Some(resolved) = rust_scope::expand(&self.imports, path) else { return };
        if let Some((module, record)) = resolved.rsplit_once("::")
            && rust_scope::generated_module(module, self.depth)
            && self.declarations.contains(record)
        {
            self.selected.insert(record.to_owned());
        }
    }

    fn local<'a>(&mut self, items: impl Iterator<Item = &'a Item>) {
        let (names, stars) = rust_scope::imports(items, false);
        self.imports.extend(names);
        rust_scope::globs(&mut self.imports, stars, self.declarations, self.depth);
    }
}

impl<'ast> Visit<'ast> for Usage<'_> {
    fn visit_item(&mut self, item: &'ast Item) {
        if !matches!(item, Item::Use(_)) {
            return syn::visit::visit_item(self, item);
        }
        // Explicit imports must resolve even when no path mentions the
        // imported name. A wildcard only needs the names actually used.
        let (paths, _) = rust_scope::imports([item], false);
        for path in paths.into_values() {
            self.select(path);
        }
    }

    // Each child is visited separately with its own resolved imports.
    fn visit_item_mod(&mut self, _: &'ast syn::ItemMod) {}

    fn visit_block(&mut self, block: &'ast syn::Block) {
        let mut items = block
            .stmts
            .iter()
            .filter_map(|stmt| match stmt {
                syn::Stmt::Item(item) => Some(item),
                _ => None,
            })
            .peekable();
        if items.peek().is_none() {
            return syn::visit::visit_block(self, block);
        }
        let parent = self.imports.clone();
        self.local(items);
        syn::visit::visit_block(self, block);
        self.imports = parent;
    }

    fn visit_path(&mut self, path: &'ast syn::Path) {
        if path.leading_colon.is_none() {
            let mut prefix = String::new();
            for segment in &path.segments {
                if !prefix.is_empty() {
                    prefix.push_str("::");
                }
                prefix.push_str(&segment.ident.unraw().to_string());
                self.select(prefix.clone());
            }
        }
        syn::visit::visit_path(self, path);
    }
}

pub fn python_identifier(name: &str, file: &str) -> Result<()> {
    use rustpython_parser::{Mode, Tok, lexer::lex};
    if matches!(lex(name, Mode::Expression).next(), Some(Ok((Tok::Name { .. }, _)))) {
        Ok(())
    } else {
        Err(tl_core::invalid(format!("{file}: cannot use Python keyword {name} as an identifier")))
    }
}

pub fn rust_identifier(name: &str) -> Result<String> {
    match name {
        "crate" | "self" | "Self" | "super" => {
            Err(tl_core::invalid(format!("invalid Rust identifier {name}")))
        }
        // syn accepts gen in older editions. The generated crate may use 2024.
        "gen" => Ok("r#gen".into()),
        _ if syn::parse_str::<syn::Ident>(name).is_err() => Ok(format!("r#{name}")),
        _ => Ok(name.into()),
    }
}
