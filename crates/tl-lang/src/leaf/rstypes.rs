use super::{
    Annotation, Map, Param, Passing, Repo, Result, Runtime, Signature, TypeSpec, invalid, list, nullable,
};
use quote::ToTokens;
use syn::{FnArg, GenericArgument, Item, Pat, PathArguments, ReturnType, Type, UseTree, Visibility};

pub(super) fn records(repo: &mut Repo<'_>, ast: &syn::File) -> Result<()> {
    let mut names = Map::new();
    for item in &ast.items {
        if let Item::Struct(s) = item
            && matches!(s.vis, Visibility::Public(_))
        {
            for attr in &s.attrs {
                if attr.path().is_ident("derive")
                    && attr
                        .parse_args_with(
                            syn::punctuated::Punctuated::<syn::Path, syn::Token![,]>::parse_terminated,
                        )
                        .is_ok_and(|derives| {
                            derives.iter().any(|p| p.segments.last().is_some_and(|id| id.ident == "Record"))
                        })
                {
                    names.insert(s.ident.to_string(), s.ident.to_string());
                    repo.records.insert(s.ident.to_string());
                }
            }
        }
    }
    for item in &ast.items {
        if let Item::Struct(s) = item
            && names.contains_key(&s.ident.to_string())
        {
            for field in &s.fields {
                ty(&field.ty, &names)?;
            }
        }
        if let Item::Enum(e) = item
            && matches!(e.vis, Visibility::Public(_))
        {
            let mut variants = Vec::new();
            for v in &e.variants {
                let mut fields = v.fields.iter();
                let Some(payload) = fields.next() else {
                    return Err(invalid("expected generated record union"));
                };
                let field = ty(&payload.ty, &names)?;
                if fields.next().is_some() || !matches!(field, TypeSpec::Named(_)) {
                    return Err(invalid("expected generated record union"));
                }
                variants.push(field);
            }
            if variants.len() < 2 {
                return Err(invalid("expected multiple output records"));
            }
            repo.unions.insert(e.ident.to_string(), variants);
        }
    }
    Ok(())
}

fn uses(tree: &UseTree, generated: bool, names: &mut Map<String, String>) {
    match tree {
        UseTree::Path(p) => uses(&p.tree, p.ident == "types", names),
        UseTree::Group(g) => {
            for branch in &g.items {
                uses(branch, generated, names);
            }
        }
        UseTree::Name(n) if generated => {
            names.insert(n.ident.to_string(), n.ident.to_string());
        }
        UseTree::Rename(r) if generated => {
            names.insert(r.rename.to_string(), r.ident.to_string());
        }
        _ => {}
    }
}

fn one(t: &Type) -> Result<&Type> {
    if let Type::Path(p) = t
        && let Some(s) = p.path.segments.last()
        && let PathArguments::AngleBracketed(a) = &s.arguments
        && a.args.len() == 1
        && let Some(GenericArgument::Type(inner)) = a.args.first()
    {
        return Ok(inner);
    }
    Err(invalid("expected a single concrete Rust generic argument"))
}

fn ty(t: &Type, names: &Map<String, String>) -> Result<TypeSpec> {
    use TypeSpec::{Blob, Bool, Bytes, Float, Int, Named, Str, Tensor, Timestamp};
    let bad = || invalid(format!("unsupported or ungenerated Rust type {}", t.to_token_stream()));
    match t {
        Type::Reference(r) => ty(&r.elem, names),
        Type::Slice(s) if s.elem.to_token_stream().to_string() == "u8" => Ok(Bytes),
        Type::Path(p) => {
            let s = p.path.segments.last().ok_or_else(bad)?;
            let name = s.ident.to_string();
            Ok(match name.as_str() {
                "Vec" => {
                    let inner = one(t)?;
                    match inner.to_token_stream().to_string().as_str() {
                        "u8" => Bytes,
                        dtype @ ("f32" | "i8" | "i16" | "i32" | "u16" | "u32" | "u64") => {
                            Tensor(vec![dtype.into()])
                        }
                        _ => list(ty(inner, names)?)?,
                    }
                }
                "Option" => nullable(ty(one(t)?, names)?)?,
                "DateTime" | "Timestamp" => Timestamp,
                "Tensor" => Tensor(vec![]),
                _ if !s.arguments.is_empty() => return Err(bad()),
                "String" | "str" => Str,
                "i64" => Int,
                "f64" => Float,
                "bool" => Bool,
                "Blob" => Blob,
                "Any" | "HashMap" | "BTreeMap" => return Err(bad()),
                _ if p.path.segments.iter().rev().nth(1).is_some_and(|p| p.ident == "types") => Named(name),
                _ => Named(names.get(&name).ok_or_else(bad)?.clone()),
            })
        }
        _ => Err(bad()),
    }
}

fn sequence(t: &Type) -> Option<&Type> {
    let bounds = match t {
        Type::ImplTrait(i) => &i.bounds,
        Type::TraitObject(i) => &i.bounds,
        Type::Reference(r) => return sequence(&r.elem),
        _ => return None,
    };
    for bound in bounds {
        if let syn::TypeParamBound::Trait(tr) = bound
            && let Some(segment) = tr.path.segments.last()
            && matches!(segment.ident.to_string().as_str(), "Iterator" | "IntoIterator")
            && let PathArguments::AngleBracketed(args) = &segment.arguments
            && let Some(GenericArgument::AssocType(a)) = args.args.first()
            && a.ident == "Item"
        {
            return Some(&a.ty);
        }
    }
    None
}

fn annotation(t: &Type, names: &Map<String, String>) -> Result<Annotation> {
    if let Some(inner) = sequence(t) {
        return Ok(Annotation::Iterator(Box::new(annotation(inner, names)?)));
    }
    if let Type::Tuple(tuple) = t {
        return Ok(Annotation::Tuple(
            tuple.elems.iter().map(|elt| annotation(elt, names)).collect::<Result<_>>()?,
        ));
    }
    if let Type::Path(p) = t
        && p.path.segments.last().is_some_and(|s| s.ident == "Vec")
    {
        let inner = one(t)?;
        if !matches!(
            inner.to_token_stream().to_string().as_str(),
            "u8" | "f32" | "i8" | "i16" | "i32" | "u16" | "u32" | "u64"
        ) {
            return Ok(Annotation::List(Box::new(annotation(inner, names)?)));
        }
    }
    Ok(Annotation::Cell(ty(t, names)?))
}

pub(super) fn signature(ast: &syn::File, symbol: &str) -> Result<Signature> {
    let mut names = Map::new();
    for item in &ast.items {
        if let Item::Use(u) = item {
            uses(&u.tree, false, &mut names);
        }
    }
    let sig = ast
        .items
        .iter()
        .find_map(|i| match i {
            Item::Fn(f) if f.sig.ident == symbol && matches!(f.vis, Visibility::Public(_)) => Some(&f.sig),
            _ => None,
        })
        .ok_or_else(|| invalid(format!("missing public Rust op {symbol}")))?;
    if sig.variadic.is_some() || !sig.generics.params.is_empty() || sig.unsafety.is_some() {
        return Err(invalid("Rust ops must be safe and concrete"));
    }
    let mut params = vec![];
    for arg in &sig.inputs {
        let FnArg::Typed(a) = arg else {
            return Err(invalid("expected typed Rust parameter"));
        };
        let Pat::Ident(i) = a.pat.as_ref() else {
            return Err(invalid("expected named Rust parameter"));
        };
        params.push(Param {
            name: i.ident.to_string(),
            ty: annotation(&a.ty, &names)?,
            passing: Passing::Either,
            default: false,
        });
    }
    let ReturnType::Type(_, ret) = &sig.output else {
        return Err(invalid("missing Rust return type"));
    };
    Ok(Signature {
        runtime: Runtime::Rust,
        hash: String::new(),
        params,
        constructor: None,
        output: annotation(ret, &names)?,
    })
}
