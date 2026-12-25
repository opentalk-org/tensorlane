//! Derive ordered field conversion for generated Rust records.
use proc_macro::TokenStream;
use quote::{format_ident, quote};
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
    let types = fields.named.iter().map(|field| &field.ty).collect::<Vec<_>>();
    let indices = (0..ids.len()).map(Index::from).collect::<Vec<_>>();
    let params = (0..ids.len()).map(|i| format_ident!("__Field{i}")).collect::<Vec<_>>();
    let columns = (0..ids.len()).map(|i| format_ident!("column_{i}")).collect::<Vec<_>>();
    quote! {
        impl ::rs_worker::Record for #name {
            const FIELD_NAMES: &'static [&'static ::core::primitive::str] = &[#(#names),*];
            type Fields = (#(#types,)*);

            fn into_fields(self) -> Self::Fields { (#(self.#ids,)*) }

            fn from_fields(fields: Self::Fields) -> Self {
                Self { #(#ids: fields.#indices,)* }
            }
        }

        #[cfg(target_os = "linux")]
        impl<'a> ::rs_worker::BorrowRecord<'a, (#(&'a #types,)*)> for #name {
            fn borrow_fields(&'a self) -> (#(&'a #types,)*) { (#(&self.#ids,)*) }
        }

        #[cfg(target_os = "linux")]
        impl<#(#params: ::rs_worker::Value + 'static),*> ::rs_worker::NestedRecord<(#(#params,)*)>
            for #name
        where
            Self: ::rs_worker::Record<Fields = (#(#params,)*)>
                + for<'a> ::rs_worker::BorrowRecord<'a, (#(&'a #params,)*)>,
        {
            fn read_record(row: ::rs_worker::RecordRow<'_>) -> ::std::io::Result<Self> {
                ::core::result::Result::Ok(<Self as ::rs_worker::Record>::from_fields((#(row.field::<#params>(#indices)?,)*)))
            }

            fn write_records(
                rows: impl ::core::iter::ExactSizeIterator<Item = ::core::option::Option<Self>>,
                out: &mut ::rs_worker::Columns,
            ) -> ::std::io::Result<()> {
                let n = rows.len();
                #(let mut #columns = ::std::vec::Vec::<#params>::with_capacity(n);)*
                for row in rows {
                    let fields = match row {
                        ::core::option::Option::Some(row) => ::rs_worker::Record::into_fields(row),
                        ::core::option::Option::None => (#(out.hidden::<#params>(#indices, n)?,)*),
                    };
                    #(#columns.push(fields.#indices);)*
                }
                #(out.column(<Self as ::rs_worker::Record>::FIELD_NAMES[#indices], #columns)?;)*
                ::core::result::Result::Ok(())
            }

            fn record_bytes(&self) -> ::core::primitive::usize {
                let fields: (#(&#params,)*) = ::rs_worker::BorrowRecord::borrow_fields(self);
                0usize #(+ ::rs_worker::Value::heap_bytes(fields.#indices))*
            }
        }
    }
    .into()
}

#[proc_macro_derive(Route)]
pub fn derive_route(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let name = &input.ident;
    let Data::Enum(body) = &input.data else {
        return syn::Error::new_spanned(name, "Route requires a generated enum").into_compile_error().into();
    };
    let ids = body.variants.iter().map(|v| &v.ident).collect::<Vec<_>>();
    let names = ids.iter().map(|v| v.unraw().to_string()).collect::<Vec<_>>();
    let Some((first, port)) = ids.first().zip(names.first()) else {
        return syn::Error::new_spanned(name, "empty route").into_compile_error().into();
    };
    quote! {
        #[cfg(target_os="linux")]
        impl ::rs_worker::RecordRoute for #name {
            fn read(input: &::rs_worker::Input,index: ::core::primitive::usize) -> ::std::io::Result<Self> {
                match input.variant() {
                    #(#names => input.record(index).map(Self::#ids),)*
                    _ => ::core::result::Result::Err(::std::io::Error::other("unexpected Rust input alternative")),
                }
            }
            fn bytes(&self) -> ::core::primitive::usize {
                match self { #(Self::#ids(row) => ::rs_worker::Value::heap_bytes(row),)* }
            }
            fn emit(row: ::core::option::Option<Self>,call:&mut ::rs_worker::Call<'_>,index: ::core::primitive::usize) -> ::std::io::Result<()> {
                match row {
                    #(::core::option::Option::Some(Self::#ids(row)) => call.route(index,#names,::core::option::Option::Some(row)),)*
                    ::core::option::Option::None => call.route::<#first>(index,#port,::core::option::Option::None),
                }
            }
        }
    }
    .into()
}
