//! Remove the documentation and the tests of a Rust AST. Documentation that a
//! procedural macro can read stays.
use super::{is_cfg_test, is_standard_attr};
use syn::{Attribute, Block, ImplItem, Item, Meta, Stmt, TraitItem};

fn is_doc_attr(attr: &Attribute) -> bool {
    attr.path().is_ident("doc") && matches!(attr.meta, Meta::NameValue(_))
}

fn strip_attrs(attrs: &mut Vec<Attribute>) {
    attrs.retain(|a| !is_doc_attr(a));
}

const STANDARD_DERIVES: &[&str] = &[
    "Clone",
    "Copy",
    "Debug",
    "Default",
    "Deserialize",
    "Eq",
    "Hash",
    "Ord",
    "PartialEq",
    "PartialOrd",
    "Serialize",
];

/// Whether `attr` derives something by code of another crate. The derives of
/// serde ignore documentation and package metadata.
pub(in crate::rust) fn custom_derive(attr: &Attribute) -> bool {
    let known = |path: &syn::Path| {
        path.segments.last().is_some_and(|s| STANDARD_DERIVES.contains(&s.ident.to_string().as_str()))
    };
    attr.path().is_ident("derive")
        && attr
            .parse_args_with(syn::punctuated::Punctuated::<syn::Path, syn::Token![,]>::parse_terminated)
            .is_ok_and(|paths| !paths.iter().all(known))
}

/// A procedural macro receives `/// text` as an attribute of its item and
/// can put it into the code it writes.
fn reads_docs(attrs: &[Attribute]) -> bool {
    attrs
        .iter()
        .any(|attr| custom_derive(attr) || attr.path().is_ident("cfg_attr") || !is_standard_attr(attr.path()))
}

pub(in crate::rust) fn normalize_file(file: &syn::File) -> syn::File {
    let mut out = file.clone();
    strip_attrs(&mut out.attrs);
    strip_items(&mut out.items);
    out
}

fn strip_items(items: &mut Vec<Item>) {
    items.retain(|item| !is_cfg_test(item_attrs(item)));
    for item in items {
        strip_item(item);
    }
}

pub(super) fn item_attrs(item: &Item) -> &[Attribute] {
    match item {
        Item::Const(i) => &i.attrs,
        Item::Enum(i) => &i.attrs,
        Item::ExternCrate(i) => &i.attrs,
        Item::Fn(i) => &i.attrs,
        Item::ForeignMod(i) => &i.attrs,
        Item::Impl(i) => &i.attrs,
        Item::Macro(i) => &i.attrs,
        Item::Mod(i) => &i.attrs,
        Item::Static(i) => &i.attrs,
        Item::Struct(i) => &i.attrs,
        Item::Trait(i) => &i.attrs,
        Item::TraitAlias(i) => &i.attrs,
        Item::Type(i) => &i.attrs,
        Item::Union(i) => &i.attrs,
        Item::Use(i) => &i.attrs,
        _ => &[],
    }
}

fn strip_item(item: &mut Item) {
    if reads_docs(item_attrs(item)) {
        return;
    }
    match item {
        Item::Const(i) => strip_attrs(&mut i.attrs),
        Item::Enum(i) => {
            strip_attrs(&mut i.attrs);
            for v in &mut i.variants {
                strip_attrs(&mut v.attrs);
                strip_fields(&mut v.fields);
            }
        }
        Item::ExternCrate(i) => strip_attrs(&mut i.attrs),
        Item::Fn(i) => {
            strip_attrs(&mut i.attrs);
            strip_block(&mut i.block);
        }
        Item::ForeignMod(i) => strip_attrs(&mut i.attrs),
        Item::Impl(i) => {
            strip_attrs(&mut i.attrs);
            i.items.retain(|sub| !is_cfg_test(impl_item_attrs(sub)));
            for sub in i.items.iter_mut().filter(|sub| !reads_docs(impl_item_attrs(sub))) {
                match sub {
                    ImplItem::Const(c) => strip_attrs(&mut c.attrs),
                    ImplItem::Fn(f) => {
                        strip_attrs(&mut f.attrs);
                        strip_block(&mut f.block);
                    }
                    ImplItem::Type(t) => strip_attrs(&mut t.attrs),
                    ImplItem::Macro(m) => strip_attrs(&mut m.attrs),
                    _ => {}
                }
            }
        }
        Item::Macro(i) => strip_attrs(&mut i.attrs),
        Item::Mod(i) => {
            strip_attrs(&mut i.attrs);
            if let Some((_, items)) = &mut i.content {
                strip_items(items);
            }
        }
        Item::Static(i) => strip_attrs(&mut i.attrs),
        Item::Struct(i) => {
            strip_attrs(&mut i.attrs);
            strip_fields(&mut i.fields);
        }
        Item::Trait(i) => {
            strip_attrs(&mut i.attrs);
            i.items.retain(|sub| !is_cfg_test(trait_item_attrs(sub)));
            for sub in i.items.iter_mut().filter(|sub| !reads_docs(trait_item_attrs(sub))) {
                match sub {
                    TraitItem::Const(c) => strip_attrs(&mut c.attrs),
                    TraitItem::Fn(f) => {
                        strip_attrs(&mut f.attrs);
                        if let Some(body) = &mut f.default {
                            strip_block(body);
                        }
                    }
                    TraitItem::Type(t) => strip_attrs(&mut t.attrs),
                    TraitItem::Macro(m) => strip_attrs(&mut m.attrs),
                    _ => {}
                }
            }
        }
        Item::TraitAlias(i) => strip_attrs(&mut i.attrs),
        Item::Type(i) => strip_attrs(&mut i.attrs),
        Item::Union(i) => {
            strip_attrs(&mut i.attrs);
            for f in &mut i.fields.named {
                strip_attrs(&mut f.attrs);
            }
        }
        Item::Use(i) => strip_attrs(&mut i.attrs),
        _ => {}
    }
}

fn impl_item_attrs(item: &ImplItem) -> &[Attribute] {
    match item {
        ImplItem::Const(i) => &i.attrs,
        ImplItem::Fn(i) => &i.attrs,
        ImplItem::Type(i) => &i.attrs,
        ImplItem::Macro(i) => &i.attrs,
        _ => &[],
    }
}

fn trait_item_attrs(item: &TraitItem) -> &[Attribute] {
    match item {
        TraitItem::Const(i) => &i.attrs,
        TraitItem::Fn(i) => &i.attrs,
        TraitItem::Type(i) => &i.attrs,
        TraitItem::Macro(i) => &i.attrs,
        _ => &[],
    }
}

fn strip_fields(fields: &mut syn::Fields) {
    for f in fields.iter_mut() {
        strip_attrs(&mut f.attrs);
    }
}

fn strip_block(block: &mut Block) {
    block.stmts.retain(|stmt| !matches!(stmt, Stmt::Item(item) if is_cfg_test(item_attrs(item))));
    for stmt in &mut block.stmts {
        if let Stmt::Item(item) = stmt {
            strip_item(item);
        }
    }
}
