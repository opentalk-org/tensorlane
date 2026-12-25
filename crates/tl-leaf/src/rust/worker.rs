//! Generate a private executable entry for checked operations.
//! The leaf is a separate library so crate-relative imports retain their meaning.
use super::{Repo, Result, Set, Sources, crate_dir, invalid, rstypes, scan_target};
use crate::{Annotation, Hash, Map, Vfs, digest};
use quote::{format_ident, quote};
use syn::parse_quote;
use syn::{FnArg, Type};
use tl_graph::{OutputDelivery, TypeSpec};

/// Input file hashes, the generated wrapper source, the Cargo build profile
/// and the operator crate's own lock file, if it has one.
type Generated = (Map<String, Hash>, String, Option<String>, Option<String>);

pub fn rust_worker(vfs: &dyn Vfs, entry: &str, symbols: &Set<String>) -> Result<Generated> {
    let vfs = Sources::new(vfs)?;
    let mut repo = Repo::new(&vfs);
    if symbols.is_empty() || !entry.ends_with(".rs") {
        return Err(invalid("expected a Rust operator crate"));
    }
    let lock = repo.root_lock(entry, "rust", "Cargo.lock")?;
    if vfs.contains(&lock) {
        repo.manifest(&lock)?;
    }
    let (file, opaque) = scan_target(&mut repo, entry)?;
    let (profile, custom_lock) = match crate_dir(&repo, entry)? {
        Some(dir) => {
            let (profile, lock) = super::cargo::build(&mut repo, dir, entry, opaque)?;
            (Some(profile), lock)
        }
        None => (None, None),
    };
    let mut arms = Vec::new();
    for symbol in symbols {
        let (mut sig, decl) = rstypes::signature(&repo, entry, file, symbol)?;
        repo.verify_records(&mut sig)?;
        if decl.asyncness.is_some() {
            return Err(invalid("Rust worker requires synchronous operations"));
        }
        let function = &decl.ident;
        let mut setup = Vec::new();
        let mut args = Vec::new();
        for (i, (param, arg)) in sig.params.iter().zip(&decl.inputs).enumerate() {
            let FnArg::Typed(arg) = arg else { unreachable!() };
            args.push(argument(&repo, &mut setup, (i, &param.name), &[], &param.ty, &arg.ty)?);
        }
        let call = quote! {operator::#function(#(#args),*)};
        // Position and field order come from the checked signature. A
        // scalar port and a generated record each supply one leg.
        let packing = |item: &Annotation| -> Result<_> {
            let parts = match item {
                Annotation::Tuple(parts) => parts.as_slice(),
                other => std::slice::from_ref(other),
            };
            let mut writes = Vec::new();
            let cols = (0..parts.len()).map(|i| format_ident!("values_{i}")).collect::<Vec<_>>();
            let indices = (0..parts.len()).map(syn::Index::from).collect::<Vec<_>>();
            for (i, (part, col)) in parts.iter().zip(&cols).enumerate() {
                writes.push(match part.cell()? {
                    TypeSpec::Named(_) => quote! {batch[#i].record(#col)?;},
                    _ => quote! {batch[#i].column("value", #col)?;},
                });
            }
            let convert = if matches!(item, Annotation::Tuple(_)) {
                quote! {std::convert::identity}
            } else {
                quote! {(|value|(value,))}
            };
            let pack = quote! {
                |row| 0usize #(+rs_worker::Value::heap_bytes(&row.#indices))*,
                |batch,rows|{
                    #(let mut #cols=Vec::with_capacity(rows.len());)*
                    for row in rows{ #(#cols.push(row.#indices);)* }
                    #(#writes)*
                    Ok(())
                }
            };
            Ok((convert, pack))
        };
        let dispatch = |batch: bool, (delivery, item): (OutputDelivery, Annotation)| -> Result<_> {
            if matches!(item, Annotation::Union(_)) {
                if batch && delivery == OutputDelivery::Iterator {
                    return Ok(
                        quote! {call.reorder(|rows|{let index=rows.start;Ok(#call)},rs_worker::RecordRoute::bytes, |call,index,rows|call.routes(index,rows))},
                    );
                }
                let values = if delivery == OutputDelivery::Single {
                    quote! {std::iter::once(Ok(result))}
                } else {
                    quote! {result.into_iter().map(Ok)}
                };
                return Ok(if batch {
                    quote! {call.lists(|rows|{let index=rows.start;Ok(#call)},|call,index,result|call.routes(index,#values))}
                } else {
                    quote! {call.independent(|call,rows|{let index=rows.start;let result=#call;call.routes(index,#values)})}
                });
            }
            if delivery == OutputDelivery::Independent {
                let Annotation::Tuple(parts) = item else { unreachable!() };
                let mut legs = Vec::new();
                for (port, part) in parts.iter().enumerate() {
                    let (convert, pack) = packing(part)?;
                    let index = syn::Index::from(port);
                    legs.push(quote! {call.leg(index,#port,result.#index.into_iter().map(#convert),#pack)?;});
                }
                return Ok(if batch {
                    quote! {call.lists(|rows|{let index=rows.start;Ok(#call)},|call,index,result|{#(#legs)* Ok(())})}
                } else {
                    quote! {call.independent(|call,rows|{let index=rows.start;let result=#call; #(#legs)* Ok(())})}
                });
            }
            let (convert, pack) = packing(&item)?;
            Ok(match (batch, delivery) {
                (false, OutputDelivery::Single) => {
                    quote! {call.scalar(|rows|{let index=rows.start;Ok(#convert(#call))},#pack)}
                }
                (true, OutputDelivery::List) => quote! {
                    call.lists(|rows|{let index=rows.start;Ok(#call)},|call,index,items|{
                        call.children(index,items.into_iter().map(#convert),#pack)
                    })
                },
                (true, OutputDelivery::Iterator) => quote! {
                    call.indexed(|rows|{let index=rows.start;Ok(#call.into_iter().map(|(i,item)|(i,#convert(item))))},#pack)
                },
                _ => {
                    quote! {call.sequence(|rows|{let index=rows.start;Ok(#call.into_iter().map(#convert))},#pack)}
                }
            })
        };
        // One executable can call the same symbol both ways. A nested
        // tuple may be valid only after the parent index or list is removed.
        let grouped = dispatch(false, sig.output.clone().output(false)?);
        let invoke = if sig.params.iter().any(|p| matches!(p.ty, Annotation::List(_)))
            && let Ok(vector) = sig.output.output(true)
            && (vector.0 != OutputDelivery::Single || matches!(vector.1, Annotation::Union(_)))
        {
            let vector = dispatch(true, vector)?;
            match grouped {
                Ok(normal) => quote! { if call.vectorized(){ #vector }else{ #normal } },
                Err(_) => quote! {call.require_vectorized()?; #vector},
            }
        } else {
            grouped?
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
    Ok((inputs, wrapper.to_string(), profile, custom_lock))
}

fn argument(
    repo: &Repo<'_>,
    setup: &mut Vec<syn::Stmt>,
    param: (usize, &str),
    path: &[usize],
    annotation: &Annotation,
    ty: &Type,
) -> Result<syn::Expr> {
    if let Type::Reference(reference) = ty {
        let value = argument(repo, setup, param, path, annotation, &reference.elem)?;
        let mutable = reference.mutability;
        return Ok(parse_quote! {&#mutable #value});
    }
    if let Annotation::Tuple(parts) = annotation {
        let Type::Tuple(tuple) = ty else { return Err(invalid("expected a tuple input")) };
        let args = parts
            .iter()
            .zip(&tuple.elems)
            .enumerate()
            .map(|(i, (part, ty))| {
                let mut path = path.to_vec();
                path.push(i);
                argument(repo, setup, param, &path, part, ty)
            })
            .collect::<Result<Vec<_>>>()?;
        return Ok(parse_quote! {(#(#args,)*)});
    }
    let (i, name) = param;
    let col = format_ident!("column_{}", setup.len());
    let item = match annotation {
        Annotation::List(item) | Annotation::Iterator(item) => item.as_ref(),
        item => item,
    };
    let (records, value): (&[String], _) = match item {
        Annotation::Cell(TypeSpec::Named(record)) => {
            (std::slice::from_ref(record), quote! {#col.record(index)?})
        }
        Annotation::Union(names) => (names, quote! {rs_worker::RecordRoute::read(&#col,index)?}),
        Annotation::Cell(TypeSpec::Str) => (&[], quote! {#col.get::<String>(0,index)?}),
        Annotation::Cell(TypeSpec::Bytes) => (&[], quote! {#col.get::<Vec<u8>>(0,index)?}),
        Annotation::Cell(_) | Annotation::List(_) => (&[], quote! {#col.get(0,index)?}),
        _ => return Err(invalid("unsupported Rust worker input")),
    };
    let variants = records.iter().map(|name| {
        let fields = &repo.records[name];
        quote! {(#name,&[#(#fields),*])}
    });
    setup.push(parse_quote! {let #col=call.input(#i,#name,&[#(#path),*],&[#(#variants),*])?;});
    Ok(match annotation {
        Annotation::List(_) if records.is_empty() => parse_quote! {#col.list(rows.clone())?},
        Annotation::List(_) if matches!(item, Annotation::Union(_)) => {
            parse_quote! {#col.group(rows.clone(),rs_worker::RecordRoute::read)?}
        }
        Annotation::List(_) => parse_quote! {#col.record_list(rows.clone(),rs_worker::Input::record)?},
        Annotation::Iterator(_) => parse_quote! {#col.iter(rows.clone(),|#col,index|Ok(#value))},
        _ => parse_quote! {#value},
    })
}

#[test]
fn worker_source_preserves_helper_bytes_and_selects_only_declared_symbols() {
    use tl_source::InMemoryVfs;
    let mut source = InMemoryVfs::default();
    source.add("ops.rs", "mod helper; pub fn foo(x:i64)->i64 { helper::one(x) } pub fn other()->i64 {0}");
    let helper = "pub fn one(x:i64)->i64 {x+1}";
    source.add("helper.rs", helper);
    let select = Set::from(["foo".into()]);
    let (a, wrapper, profile, _) = rust_worker(&source, "ops.rs", &select).unwrap();
    assert!(profile.is_none());
    assert!(wrapper.contains("foo") && !wrapper.contains("other"));
    assert_eq!(a.len(), 2);
    source.add("helper.rs", format!("{helper}\n"));
    let (b, same, _, _) = rust_worker(&source, "ops.rs", &select).unwrap();
    assert_eq!(wrapper, same);
    assert_ne!(a["helper.rs"], b["helper.rs"], "helper byte change not reflected in build");
    assert!(rust_worker(&source, "ops.rs", &Set::from(["unknown".into()])).is_err());
}
