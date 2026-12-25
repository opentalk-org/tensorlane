//! Unpack a loop's explicit return tuple into positional bindings.
//!
//! `let (a, b) = loop { ... return (x, y) }` lowers exactly like
//! `let $loopN = loop { ... return (x, y) }` followed by `let a = $loopN.x`
//! and `let b = $loopN.y`. The loop node, its ports and every lineage are
//! therefore independent of the surface form: binding names never enter a hash.
use crate::{Binding, Compiler, Expr, Item, Result, invalid, key};

impl Compiler<'_> {
    pub(crate) fn unpack_loop(&mut self, file: &str, b: &Binding) -> Result<()> {
        let Expr::Loop { result, .. } = &b.value else { unreachable!("caller matched a loop") };
        if !b.variants.is_empty() {
            return Err(invalid("typed alternatives require a record union result"));
        }
        // Without a return, the loop exports every top-level binding. Their
        // order is not a declared result order, so positions would be ambiguous.
        let Some(result) = result else {
            return Err(invalid(format!(
                "unpacking a loop into ({}) requires an explicit return (...) listing its results in order",
                b.names.join(", ")
            )));
        };
        let returned = match result.as_ref() {
            Expr::Tuple(items) => items.iter().collect::<Vec<_>>(),
            single => vec![single],
        };
        if returned.len() != b.names.len() {
            return Err(invalid(format!(
                "wrong return arity for loop: {} names bound, {} returned",
                b.names.len(),
                returned.len()
            )));
        }
        // The hidden binding owns the loop exactly as a named one would. Its
        // `$` prefix keeps it out of the public source map and tune selectors.
        self.scopes += 1;
        let hidden = key(file, &format!("$loop{}", self.scopes));
        let binding = Binding { names: vec![hidden.rsplit_once(':').unwrap().1.into()], ..b.clone() };
        self.idx.defs.insert(hidden.clone(), Item::Let(binding));
        self.table(&hidden)?;
        // Bind by return position. Loop ports follow body declaration order,
        // so always map through the named export, never through the index.
        for (name, item) in b.names.iter().zip(returned) {
            let Expr::Ref(output) = item else { return Err(invalid("expected loop return name")) };
            let export = format!("{hidden}.{output}");
            let table = self.table(&export)?.clone();
            let public = key(file, name);
            self.copy_record(&public, &export);
            self.alias(&public, &export);
            self.persist.copy_table(&export, &public);
            self.bind_table(public, table);
        }
        Ok(())
    }
}
