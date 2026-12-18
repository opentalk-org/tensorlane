//! Derive ordered field conversion for generated Rust records.
use proc_macro::TokenStream;
use quote::quote;
use syn::{Data, DeriveInput, Fields, Index, ext::IdentExt, parse_macro_input};

#[proc_macro_derive(Record)]
pub fn derive_record(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let name = &input.ident;
    let Data::Struct(body) = &input.data else {
        return syn::Error::new_spanned(name, "Record requires a struct").into_compile_error().into();
    };
    let Fields::Named(fields) = &body.fields else {
        return syn::Error::new_spanned(name, "Record requires named fields").into_compile_error().into();
    };
    if fields.named.is_empty() || !input.generics.params.is_empty() {
        return syn::Error::new_spanned(name, "Record requires a nonempty concrete schema")
            .into_compile_error()
            .into();
    }
    let ids = fields.named.iter().map(|field| field.ident.as_ref().unwrap()).collect::<Vec<_>>();
    let names = ids.iter().map(|id| id.unraw().to_string());
    let types = fields.named.iter().map(|field| &field.ty);
    let indices = (0..ids.len()).map(Index::from);
    quote! {
        impl ::rs_worker::Record for #name {
            const FIELD_NAMES: &'static [&'static ::core::primitive::str] = &[#(#names),*];
            type Fields = (#(#types,)*);

            fn into_fields(self) -> Self::Fields { (#(self.#ids,)*) }

            fn from_fields(fields: Self::Fields) -> Self {
                Self { #(#ids: fields.#indices,)* }
            }
        }
    }
    .into()
}
