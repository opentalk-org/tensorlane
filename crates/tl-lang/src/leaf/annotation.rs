//! Containers at the function boundary are interpreted before storing cells.
use super::{Repo, Result, TypeSpec, invalid, list};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Annotation {
    /// A class with named RPC methods and no table-producing call.
    Service,
    Cell(TypeSpec),
    List(Box<Self>),
    Iterator(Box<Self>),
    Tuple(Vec<Self>),
    Union(Vec<String>),
}

impl Annotation {
    pub fn cell(&self) -> Result<TypeSpec> {
        match self {
            Self::Cell(ty) => Ok(ty.clone()),
            Self::List(item) => list(item.cell()?),
            _ => Err(invalid("expected one stored element")),
        }
    }

    pub fn alternatives(types: impl IntoIterator<Item = Self>) -> Result<Self> {
        let mut names = vec![];
        for item in types {
            match item {
                Self::Cell(TypeSpec::Named(name)) => names.push(name),
                Self::Union(items) => names.extend(items),
                _ => return Err(invalid("alternatives must be generated records")),
            }
        }
        names.sort();
        if names.len() < 2 || names.windows(2).any(|p| p[0] == p[1]) {
            return Err(invalid("expected distinct union members"));
        }
        Ok(Self::Union(names))
    }

    pub(super) fn resolve(&mut self, repo: &Repo<'_>) -> Result<()> {
        match self {
            Self::Service => (),
            Self::Tuple(items) => {
                if items.len() < 2 {
                    return Err(invalid("expected at least two tuple members"));
                }
                for item in items {
                    item.resolve(repo)?;
                }
            }
            Self::List(inner) | Self::Iterator(inner) => inner.resolve(repo)?,
            Self::Cell(TypeSpec::Named(name)) if repo.unions.contains_key(name) => {
                *self = Self::alternatives(repo.unions[name].iter().cloned().map(Self::Cell))?;
                self.resolve(repo)?;
            }
            Self::Cell(ty) => {
                let mut inner = &*ty;
                while let TypeSpec::List(elem) | TypeSpec::Nullable(elem) = inner {
                    inner = elem;
                }
                if let TypeSpec::Named(name) = inner
                    && !repo.records.contains(name)
                {
                    return Err(invalid(format!("expected a generated record for {name}")));
                }
            }
            Self::Union(names) => {
                for name in names {
                    if !repo.records.contains(name) {
                        return Err(invalid(format!("expected a generated record for {name}")));
                    }
                }
            }
        }
        Ok(())
    }
}
