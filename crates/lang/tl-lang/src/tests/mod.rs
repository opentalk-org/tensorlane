mod codegen;
#[path = "../../tests/fixtures/mod.rs"]
mod fixtures;
mod rowtypes;
fn inspect(vfs: &dyn tl_source::Vfs, path: &str, symbol: &str) -> tl_core::Result<tl_leaf::Signature> {
    tl_leaf::inspect_in(&tl_leaf::Sources::new(vfs)?, path, symbol)
}
mod query;
mod sources;
