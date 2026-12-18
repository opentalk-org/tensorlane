//! Generate a private executable entry for checked standalone operations.
//! The leaf is a separate library so crate-relative imports retain their meaning.
use super::{Repo, Result, Set, Sources, crate_dir, invalid, rstypes, source};
use crate::leaf::{Annotation, Hash, Map, Vfs, digest};
use quote::{format_ident, quote};
use syn::{FnArg, Item, Type, ext::IdentExt};
use tl_graph::TypeSpec;

// Record tuples follow the generated declaration, never sorted argument keys.
fn fields(repo: &Repo<'_>, name: &str) -> Result<Vec<String>> {
    for path in repo.hashes.keys().filter(|path| super::basename(path) == "types.rs") {
        for item in &repo.vfs.rust(path)?.items {
            if let Item::Struct(s) = item
                && s.ident.unraw() == name
            {
                return s
                    .fields
                    .iter()
                    .map(|f| {
                        f.ident
                            .as_ref()
                            .map(|i| i.unraw().to_string())
                            .ok_or_else(|| invalid("unnamed record field"))
                    })
                    .collect();
            }
        }
    }
    Err(invalid(format!("missing generated record {name}")))
}

pub fn rust_worker(vfs: &dyn Vfs, entry: &str, symbols: &Set<String>) -> Result<(Map<String, Hash>, String)> {
    let vfs = Sources::new(vfs)?;
    let mut repo = Repo::new(&vfs);
    if symbols.is_empty() || !entry.ends_with(".rs") || crate_dir(&repo, entry).is_some() {
        return Err(invalid("expected a standalone Rust operator crate"));
    }
    let lock = repo.root_lock(entry, "rust", "Cargo.lock")?;
    if vfs.contains(&lock) {
        repo.manifest(&lock)?;
    }
    let file = source(&mut repo, entry)?;
    let mut arms = Vec::new();
    for symbol in symbols {
        let (sig, decl) = rstypes::signature(&repo, entry, file, symbol)?;
        if decl.asyncness.is_some() {
            return Err(invalid("Rust worker requires synchronous operations"));
        }
        let function = &decl.ident;
        let mut setup = Vec::new();
        let mut args = Vec::new();
        for (i, (param, arg)) in sig.params.iter().zip(&decl.inputs).enumerate() {
            let name = &param.name;
            let col = format_ident!("column_{i}");
            let item = match &param.ty {
                Annotation::List(item) | Annotation::Iterator(item) => item.as_ref(),
                item => item,
            };
            let (names, value) = match item {
                Annotation::Cell(TypeSpec::Named(record)) => {
                    let names = fields(&repo, record)?;
                    let positions = 0..names.len();
                    (names, quote! {rs_worker::Record::from_fields((#(#col.get(#positions,index)?,)*))})
                }
                Annotation::Cell(_) if matches!(arg,FnArg::Typed(a) if matches!(&*a.ty,Type::Reference(r) if matches!(&*r.elem,Type::Path(t) if t.path.is_ident("str")))) => {
                    (Vec::new(), quote! {#col.get::<String>(0,index)?})
                }
                Annotation::Cell(_) | Annotation::List(_) => (Vec::new(), quote! {#col.get(0,index)?}),
                _ => return Err(invalid("unsupported Rust worker input")),
            };
            let primitive = names.is_empty();
            setup.push(quote! {let #col=call.input(#i,#name,&[#(#names),*])?;});
            let value = match &param.ty {
                Annotation::List(_) if primitive => quote! {#col.list(rows.clone())?},
                Annotation::List(_) => quote! {#col.gather(rows.clone(),|#col,index|Ok(#value))?},
                Annotation::Iterator(_) => quote! {#col.iter(rows.clone(),|#col,index|Ok(#value))},
                _ => value,
            };
            let borrowed = matches!(arg,FnArg::Typed(a) if matches!(*a.ty,Type::Reference(_)));
            args.push(if borrowed {
                quote! {&#value}
            } else {
                value
            });
        }
        let call = quote! {operator::#function(#(#args),*)};
        // Position and field order come from the checked signature. A
        // scalar port and a generated record each supply one leg.
        let packing = |item: &Annotation| -> Result<_> {
            let parts = match item {
                Annotation::Tuple(parts) => parts.as_slice(),
                other => std::slice::from_ref(other),
            };
            let mut locals = Vec::new();
            let mut converted = Vec::new();
            let mut views = Vec::new();
            let mut names = Vec::new();
            let mut ports = Vec::new();
            for (i, part) in parts.iter().enumerate() {
                let local = format_ident!("leg_{i}");
                let pos = syn::Index::from(i);
                if let Annotation::Cell(TypeSpec::Named(name)) = part {
                    converted.push(quote! {rs_worker::Record::into_fields(#local)});
                    for (j, field) in fields(&repo, name)?.into_iter().enumerate() {
                        let field_pos = syn::Index::from(j);
                        views.push(quote! {row.#pos.#field_pos});
                        names.push(field);
                        ports.push(i);
                    }
                } else {
                    converted.push(quote! {#local});
                    views.push(quote! {row.#pos});
                    names.push("value".to_owned());
                    ports.push(i);
                }
                locals.push(local);
            }
            let pattern = if matches!(item, Annotation::Tuple(_)) {
                quote! {(#(#locals,)*)}
            } else {
                quote! {#(#locals)*}
            };
            let convert = quote! {(|#pattern|(#(#converted,)*))};
            let cols = (0..views.len()).map(|i| format_ident!("values_{i}")).collect::<Vec<_>>();
            let pack = quote! {
                |row| 0usize #(+rs_worker::Value::bytes(&#views))*,
                |batch,rows|{
                    #(let mut #cols=Vec::with_capacity(rows.len());)*
                    for row in rows{ #(#cols.push(#views);)* }
                    #(batch[#ports].column(#names,#cols);)*
                }
            };
            Ok((convert, pack))
        };
        let invoke = match &sig.output {
            Annotation::Tuple(parts) if parts.iter().all(|p| matches!(p, Annotation::List(_))) => {
                let mut legs = Vec::new();
                for (port, part) in parts.iter().enumerate() {
                    let Annotation::List(item) = part else { unreachable!() };
                    let (convert, pack) = packing(item)?;
                    let index = syn::Index::from(port);
                    legs.push(quote! {call.leg(index,#port,result.#index.into_iter().map(#convert),#pack)?;});
                }
                quote! {call.independent(|call,rows|{let index=rows.start;let result=#call; #(#legs)* Ok(())})}
            }
            Annotation::Cell(_) | Annotation::Tuple(_) => {
                let (convert, pack) = packing(&sig.output)?;
                quote! {call.scalar(|rows|{let index=rows.start;Ok(#convert(#call))},#pack)}
            }
            Annotation::List(item) | Annotation::Iterator(item) => {
                let (convert, pack) = packing(item)?;
                quote! {call.sequence(|rows|{let index=rows.start;Ok(#call.into_iter().map(#convert))},#pack)}
            }
            _ => return Err(invalid("unsupported Rust worker output")),
        };
        arms.push(quote! {#symbol=>{#(#setup)* #invoke}});
    }
    let wrapper = quote! { rs_worker::worker!(#entry, call, {#(#arms,)*}); };
    let mut inputs = Map::new();
    for key in repo.hashes.keys() {
        let path = key.strip_suffix("\0literal").unwrap_or(key);
        inputs.insert(path.to_string(), digest("rust-input", vfs.bytes(path)?.chunks(64 << 10)));
    }
    vfs.ensure_current()?;
    Ok((inputs, wrapper.to_string()))
}

#[test]
fn worker_source_preserves_helper_bytes_and_selects_only_declared_symbols() {
    use tl_source::InMemoryVfs;
    let mut source = InMemoryVfs::default();
    source.add("ops.rs", "mod helper; pub fn foo(x:i64)->i64 { helper::one(x) } pub fn other()->i64 {0}");
    let helper = "pub fn one(x:i64)->i64 {x+1}";
    source.add("helper.rs", helper);
    let select = Set::from(["foo".into()]);
    let (a, wrapper) = rust_worker(&source, "ops.rs", &select).unwrap();
    assert!(wrapper.contains("foo") && !wrapper.contains("other"));
    assert_eq!(a.len(), 2);
    source.add("helper.rs", format!("{helper}\n"));
    let (b, same) = rust_worker(&source, "ops.rs", &select).unwrap();
    assert_eq!(wrapper, same);
    assert_ne!(a["helper.rs"], b["helper.rs"], "helper byte change not reflected in build");
    assert!(rust_worker(&source, "ops.rs", &Set::from(["unknown".into()])).is_err());
}
