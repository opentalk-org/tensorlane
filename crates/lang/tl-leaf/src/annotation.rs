//! Containers at the function boundary are interpreted before storing cells.
use super::{Repo, Result, TypeSpec, invalid, list};
use tl_graph::OutputDelivery;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Annotation {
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

    pub(crate) fn alternatives(types: impl IntoIterator<Item = Self>) -> Result<Self> {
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
                    && !repo.records.contains_key(name)
                {
                    return Err(invalid(format!("expected a generated record for {name}")));
                }
            }
            Self::Union(names) => {
                for name in names {
                    if !repo.records.contains_key(name) {
                        return Err(invalid(format!("expected a generated record for {name}")));
                    }
                }
            }
        }
        Ok(())
    }
}

impl Annotation {
    /// Resolve delivery before packing cells, in the compiler and in generated adapters.
    pub fn output(self, vectorized: bool) -> Result<(OutputDelivery, Self)> {
        use Annotation::*;
        let logical = if vectorized { remove_batch(self)? } else { self };
        Ok(match logical {
            List(inner) => (OutputDelivery::List, *inner),
            Iterator(inner) => (OutputDelivery::Iterator, *inner),
            Tuple(parts) if parts.iter().all(|p| matches!(p, List(_))) => {
                let items = parts
                    .into_iter()
                    .map(|p| match p {
                        List(inner) => *inner,
                        _ => unreachable!(),
                    })
                    .collect();
                (OutputDelivery::Independent, Tuple(items))
            }
            item => (OutputDelivery::Single, item),
        })
    }
}
fn remove_batch(annotation: Annotation) -> Result<Annotation> {
    use Annotation::*;
    match annotation {
        List(inner) => Ok(*inner),
        Iterator(inner) => {
            if let Tuple(mut parts) = *inner
                && parts.len() == 2
                && parts[0] == Cell(TypeSpec::Int)
            {
                return Ok(Iterator(Box::new(parts.remove(1))));
            }
            Err(invalid("batched expansion must yield (parent_index, child)"))
        }
        _ => Err(invalid("batched calls require an aligned outer list")),
    }
}
