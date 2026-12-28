//! The schema of an `external` declaration by its fields. A declaration that
//! moves may name its type through another import, and two types with one name
//! may differ, so the spelled name says nothing about the schema.
use crate::index::{import_path, namespace};
use crate::{Map, Result, Schema, TypeSpec, syntax};
use syntax::{ExternalSchema, Item};
use tl_core::{Hash, digest};
use tl_source::Vfs;

pub(super) struct Types<'a> {
    vfs: &'a dyn Vfs,
    files: Vec<String>,
    parsed: Map<String, Vec<Item>>,
}

impl<'a> Types<'a> {
    pub fn new(vfs: &'a dyn Vfs) -> Self {
        let files = vfs.paths().into_iter().filter(|path| path.ends_with(".tlane")).collect();
        Self { vfs, files, parsed: Map::new() }
    }

    pub fn items(&mut self, file: &str) -> Result<Vec<Item>> {
        if let Some(items) = self.parsed.get(file) {
            return Ok(items.clone());
        }
        let items = syntax::parse(&self.vfs.text(file)?)?;
        self.parsed.insert(file.to_owned(), items.clone());
        Ok(items)
    }

    pub fn fingerprint(&mut self, file: &str, schema: &ExternalSchema) -> Result<Hash> {
        let resolved = match schema {
            ExternalSchema::Inline(fields) => Some((file.to_owned(), fields.clone())),
            ExternalSchema::Named(name) => self.record(file, name)?,
        };
        let text = match resolved {
            Some((home, mut fields)) => {
                for field in &mut fields {
                    self.expand(&home, &mut field.ty)?;
                }
                format!("{:?}", ExternalSchema::Inline(fields))
            }
            // The check that follows reports the missing type.
            None => format!("{schema:?}"),
        };
        Ok(digest("root-schema-v1", [text]))
    }

    // Only the element of a list may name a type, and its fields are flat.
    fn expand(&mut self, file: &str, ty: &mut TypeSpec) -> Result<()> {
        match ty {
            TypeSpec::Nullable(inner) | TypeSpec::List(inner) => self.expand(file, inner),
            TypeSpec::Named(name) => {
                if let Some((_, fields)) = self.record(file, name)? {
                    let exported = name.rsplit('.').next().unwrap_or_default().to_owned();
                    *ty = TypeSpec::Record(exported, fields);
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// The fields of a type as `file` names it, and the file that declares it.
    fn record(&mut self, file: &str, name: &str) -> Result<Option<(String, Schema)>> {
        let items = self.items(file)?;
        if let Some(fields) = declared(&items, name) {
            return Ok(Some((file.to_owned(), fields)));
        }
        let (space, exported) = name.rsplit_once('.').unwrap_or(("", name));
        for item in &items {
            let Item::Import { path, alias, names, .. } = item else { continue };
            let Ok(pattern) = glob::Pattern::new(&import_path(file, path)?) else { continue };
            if !names.is_empty() {
                continue;
            }
            for other in self.files.clone() {
                if namespace(&pattern, alias.as_deref(), &other).as_deref() == Some(space)
                    && let Some(fields) = declared(&self.items(&other)?, exported)
                {
                    return Ok(Some((other, fields)));
                }
            }
        }
        Ok(None)
    }
}

fn declared(items: &[Item], name: &str) -> Option<Schema> {
    items.iter().find_map(|item| match item {
        Item::Record(record, fields) if record == name => Some(fields.clone()),
        _ => None,
    })
}
