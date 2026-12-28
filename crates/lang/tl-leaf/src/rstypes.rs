pub(crate) mod scope;

use super::{
    Annotation, Map, Param, Passing, Repo, Result, Runtime, Signature, TypeSpec, invalid, list, nullable,
};
use quote::ToTokens;
use syn::{
    FnArg, GenericArgument, Item, Pat, PathArguments, ReturnType, Type, UseTree, Visibility, ext::IdentExt,
};

pub(super) fn records<'v>(repo: &mut Repo<'v>, file: &str, ast: &'v syn::File) -> Result<()> {
    // Rust vectors erase tensor dimensions. Only an exact match to this
    // snapshot's generated file lets us use the checked .tlane field types.
    let generated = repo.vfs.is_generated(file);
    let imports = scope::names(repo, file, ast)?;
    let mut names = imports.clone();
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
                            derives.iter().any(|p| resolved(p, &imports).as_deref() == Some("Record"))
                        })
                {
                    if !matches!(s.fields, syn::Fields::Named(_))
                        || s.fields.is_empty()
                        || !s.generics.params.is_empty()
                    {
                        return Err(invalid("Record requires a concrete struct with named fields"));
                    }
                    let name = s.ident.unraw().to_string();
                    names.insert(name.clone(), format!("types::{name}"));
                    let fields =
                        s.fields.iter().map(|f| f.ident.as_ref().unwrap().unraw().to_string()).collect();
                    repo.records.insert(name, fields);
                }
            }
        }
    }
    let scope = scope::Scope::new(names, ast);
    for item in &ast.items {
        if !generated
            && let Item::Struct(s) = item
            && scope.names.get(&s.ident.unraw().to_string()).is_some_and(|p| p.starts_with("types::"))
        {
            for field in &s.fields {
                ty(&field.ty, &scope)?;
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
                let field = ty(&payload.ty, &scope)?;
                if fields.next().is_some() || !matches!(field, TypeSpec::Named(_)) {
                    return Err(invalid("expected generated record union"));
                }
                variants.push(field);
            }
            if variants.len() < 2 {
                return Err(invalid("expected multiple output records"));
            }
            repo.unions.insert(e.ident.unraw().to_string(), variants);
        }
    }
    Ok(())
}

pub(super) fn use_tree(
    tree: &UseTree,
    prefix: &str,
    names: &mut Map<String, String>,
    globs: &mut Vec<String>,
) {
    match tree {
        UseTree::Path(p) => use_tree(&p.tree, &format!("{prefix}{}::", p.ident.unraw()), names, globs),
        UseTree::Group(g) => {
            for branch in &g.items {
                use_tree(branch, prefix, names, globs);
            }
        }
        UseTree::Name(n) if n.ident == "self" => {
            let module = prefix.trim_end_matches("::");
            if let Some(name) = module.rsplit("::").next() {
                names.insert(name.into(), module.into());
            }
        }
        UseTree::Name(n) => {
            let name = n.ident.unraw().to_string();
            names.insert(name.clone(), format!("{prefix}{name}"));
        }
        UseTree::Rename(r) if r.ident == "self" => {
            names.insert(r.rename.unraw().to_string(), prefix.trim_end_matches("::").into());
        }
        UseTree::Rename(r) => {
            names.insert(r.rename.unraw().to_string(), format!("{prefix}{}", r.ident.unraw()));
        }
        UseTree::Glob(_) => globs.push(prefix.trim_end_matches("::").to_owned()),
    }
}

fn resolved(path: &syn::Path, names: &Map<String, String>) -> Option<String> {
    let mut segments = path.segments.iter().peekable();
    let mut full = String::new();
    while let Some(segment) = segments.next() {
        if segments.peek().is_some() && !segment.arguments.is_empty() {
            return None;
        }
        let ident = segment.ident.unraw().to_string();
        if !full.is_empty() {
            full.push_str("::");
        }
        full.push_str(&ident);
    }
    if path.leading_colon.is_none() {
        full = scope::expand(names, full)?;
    }
    let absolute = path.leading_colon.is_some() || full.starts_with("::");
    if full.starts_with("::") {
        full.drain(..2);
    }
    let Some((prefix, name)) = full.rsplit_once("::") else {
        // Neither the worker SDK nor chrono is in the Rust prelude.
        let external =
            matches!(full.as_str(), "Blob" | "Tensor" | "Timestamp" | "Record" | "Utc" | "DateTime");
        return (!absolute && !external).then_some(full);
    };
    let allowed = match prefix {
        "types" | "crate::types" | "self::types" | "super::types" if !absolute => {
            return Some(format!("types::{name}"));
        }
        "std::primitive" | "core::primitive" => primitive(name),
        "alloc::string" | "std::string" => name == "String",
        "alloc::vec" | "std::vec" => name == "Vec",
        "core::option" | "std::option" => name == "Option",
        "core::iter" | "std::iter" => matches!(name, "Iterator" | "IntoIterator"),
        "core::marker" | "std::marker" => matches!(name, "Send" | "Sync" | "Unpin"),
        // A bare f16 without a worker import is an unstable Rust primitive.
        "rs_worker" if name == "f16" => return Some(full),
        "rs_worker" => matches!(name, "Blob" | "Tensor" | "Timestamp" | "Record"),
        "chrono" | "chrono::prelude" | "rs_worker::chrono" | "rs_worker::chrono::prelude" => {
            matches!(name, "Utc" | "DateTime")
        }
        _ => false,
    };
    allowed.then(|| name.to_owned())
}

fn primitive(name: &str) -> bool {
    matches!(
        name,
        "str" | "bool" | "i8" | "i16" | "i32" | "i64" | "u8" | "u16" | "u32" | "u64" | "f32" | "f64"
    )
}

fn simple(t: &Type, names: &Map<String, String>) -> Option<String> {
    let Type::Path(p) = t else { return None };
    if p.qself.is_some() || !p.path.segments.last()?.arguments.is_empty() {
        return None;
    }
    resolved(&p.path, names)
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

// Vec<u8> and numeric vectors are cells only for the primitive element
// types. A generated record imported under that name shadows the prelude.
fn packed(t: &Type, names: &Map<String, String>) -> Option<TypeSpec> {
    let name = simple(t, names)?;
    match name.as_str() {
        "u8" => Some(TypeSpec::Bytes),
        "rs_worker::f16" => Some(TypeSpec::Tensor(vec!["f16".into()])),
        "f32" | "i8" | "i16" | "i32" | "u16" | "u32" | "u64" => Some(TypeSpec::Tensor(vec![name])),
        _ => None,
    }
}

fn ty(t: &Type, scope: &scope::Scope) -> Result<TypeSpec> {
    let names = &scope.names;
    use TypeSpec::{Blob, Bool, Bytes, Float, Int, Named, Str, Tensor, Timestamp};
    let bad = || invalid(format!("unsupported or ungenerated Rust type {}", t.to_token_stream()));
    match t {
        Type::Reference(r) => ty(&r.elem, scope),
        Type::Slice(s) if packed(&s.elem, names) == Some(Bytes) => Ok(Bytes),
        Type::Path(p) if p.qself.is_none() => {
            if let Some(ident) = p.path.get_ident()
                && let Some(alias) = scope.aliases.get(&ident.unraw().to_string())
            {
                return Ok(alias.clone());
            }
            let name = resolved(&p.path, names).ok_or_else(bad)?;
            let generic = !p.path.segments.last().ok_or_else(bad)?.arguments.is_empty();
            Ok(match name.as_str() {
                "Vec" => {
                    let inner = one(t)?;
                    if let Some(cell) = packed(inner, names) {
                        return Ok(cell);
                    }
                    list(ty(inner, scope)?)?
                }
                "Option" => nullable(ty(one(t)?, scope)?)?,
                "DateTime" if generic && simple(one(t)?, names).as_deref() == Some("Utc") => Timestamp,
                "Tensor" => {
                    let dtype = if generic {
                        match simple(one(t)?, names).as_deref() {
                            Some("rs_worker::f16") => "f16".into(),
                            Some(s) if primitive(s) && s != "str" => s.into(),
                            _ => return Err(bad()),
                        }
                    } else {
                        "f64".into()
                    };
                    Tensor(vec![dtype])
                }
                _ if generic => return Err(bad()),
                "String" | "str" => Str,
                "i64" => Int,
                "f64" => Float,
                "bool" => Bool,
                "Blob" => Blob,
                "Timestamp" => Timestamp,
                _ => Named(name.strip_prefix("types::").ok_or_else(bad)?.into()),
            })
        }
        _ => Err(bad()),
    }
}

fn sequence<'a>(t: &'a Type, names: &Map<String, String>) -> Option<&'a Type> {
    let bounds = match t {
        Type::ImplTrait(i) => &i.bounds,
        Type::TraitObject(i) => &i.bounds,
        Type::Reference(r) => return sequence(&r.elem, names),
        _ => return None,
    };
    let mut item = None;
    for bound in bounds {
        let path = match bound {
            syn::TypeParamBound::Lifetime(_) => continue,
            syn::TypeParamBound::Trait(tr) => &tr.path,
            _ => return None,
        };
        let args = &path.segments.last()?.arguments;
        match resolved(path, names)?.as_str() {
            "Send" | "Sync" | "Unpin" if args.is_empty() => continue,
            "Iterator" | "IntoIterator" if item.is_none() => (),
            _ => return None,
        }
        let PathArguments::AngleBracketed(args) = args else { return None };
        let GenericArgument::AssocType(binding) = args.args.first()? else { return None };
        if args.args.len() != 1 || binding.ident != "Item" || binding.generics.is_some() {
            return None;
        }
        item = Some(&binding.ty);
    }
    item
}

fn annotation(t: &Type, scope: &scope::Scope) -> Result<Annotation> {
    let names = &scope.names;
    if let Some(inner) = sequence(t, names) {
        return Ok(Annotation::Iterator(Box::new(annotation(inner, scope)?)));
    }
    if let Type::Tuple(tuple) = t {
        return Ok(Annotation::Tuple(
            tuple.elems.iter().map(|elt| annotation(elt, scope)).collect::<Result<_>>()?,
        ));
    }
    if let Type::Path(p) = t
        && p.qself.is_none()
        && resolved(&p.path, names).as_deref() == Some("Vec")
        && p.path.segments.last().is_some_and(|s| !s.arguments.is_empty())
    {
        let inner = one(t)?;
        if let Some(cell) = packed(inner, names) {
            return Ok(Annotation::Cell(cell));
        }
        return Ok(Annotation::List(Box::new(annotation(inner, scope)?)));
    }
    Ok(Annotation::Cell(ty(t, scope)?))
}

pub(super) fn signature<'v>(
    repo: &Repo<'v>,
    file: &str,
    ast: &'v syn::File,
    symbol: &str,
) -> Result<(Signature, &'v syn::Signature)> {
    let scope = scope::Scope::new(scope::names(repo, file, ast)?, ast);
    let sig = ast
        .items
        .iter()
        .find_map(|i| match i {
            Item::Fn(f) if f.sig.ident.unraw() == symbol && matches!(f.vis, Visibility::Public(_)) => {
                Some(&f.sig)
            }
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
            name: i.ident.unraw().to_string(),
            ty: annotation(&a.ty, &scope)?,
            passing: Passing::Either,
            default: false,
            default_literal: None,
        });
    }
    let ReturnType::Type(_, ret) = &sig.output else {
        return Err(invalid("missing Rust return type"));
    };
    Ok((
        Signature {
            source: Default::default(),
            runtime: Runtime::Rust,
            hash: String::new(),
            params,
            constructor: None,
            output: annotation(ret, &scope)?,
        },
        sig,
    ))
}
