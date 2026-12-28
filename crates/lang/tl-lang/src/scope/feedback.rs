//! A state of a loop: a spread of outside tables and tables of the body. The
//! body reads the seed in iteration 1 and the previous result thereafter.
use super::{
    Compiler, Expr, InputSpec, OpKind, PersistMode, PortRef, Result, Schema, Set, digest, new_node, port,
};
use Expr::{Extend, List, Ref, Spread};

/// Whether a writer of a spread can come from the body of its loop. A spread
/// of outside tables alone holds the same rows in every iteration.
fn fed_back(writer: &Expr, names: &[String]) -> bool {
    let Spread(table) = writer else { return false };
    !matches!(table.projections().0, Ref(name) if !names.iter().any(|own| {
        name.strip_prefix(own.as_str()).is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
    }))
}

impl Compiler<'_> {
    /// Bind `local` to the rows that the body of loop `k` reads as its state.
    /// Returns the columns they are given, or `None` for an ordinary binding.
    pub(super) fn placeholder(
        &mut self,
        k: &str,
        scope: &str,
        (local, value): (&str, &Expr),
        names: &[String],
        index: usize,
        origins: &mut Set<String>,
    ) -> Result<Option<Schema>> {
        let (expr, shared) = value.source().projections();
        let List(items) = expr else { return Ok(None) };
        let Some(Spread(first)) = items.first() else { return Ok(None) };
        let (Ref(seed), individual) = first.projections() else { return Ok(None) };
        if names.contains(seed) || !items.iter().any(|writer| fed_back(writer, names)) {
            return Ok(None);
        }
        let mut seed = crate::source::project(
            self.table(&self.idx.resolve(scope, seed))?,
            individual.into_iter().chain(shared),
            &mut Default::default(),
        )?;
        seed.collect_origins(origins, seed.columns.keys().map(String::as_str));
        let schema = self.feedback.get(local).cloned().unwrap_or_else(|| {
            let mut schema = seed.schema.clone();
            // A spread can repeat rows, so its result has no key.
            schema.iter_mut().for_each(|field| field.key = false);
            schema
        });
        if schema != seed.schema {
            seed = self.convert(k, &seed, &schema)?;
        }
        let mut node = new_node(
            OpKind::Input(InputSpec::Feedback(index)),
            digest("feedback", [index.to_string()]),
            schema.clone(),
        );
        node.inputs.insert("seed".into(), seed.row);
        for (j, field) in schema.iter().enumerate() {
            node.inputs.insert(format!("seed.{j}"), seed.columns[&field.name].clone());
        }
        let table = self.emit(local, node, PersistMode::Ephemeral)?;
        self.map.tables.insert(local.into(), table);
        Ok(Some(schema))
    }

    /// Iteration 1 reads the seed itself. Give it the columns of the state
    /// with a spread of one writer, outside the loop.
    fn convert(&mut self, k: &str, seed: &PortRef, schema: &Schema) -> Result<PortRef> {
        let mut node =
            new_node(OpKind::Union, digest("loop-seed", [tl_graph::schema_hash(schema)]), schema.clone());
        node.inputs.insert("0".into(), seed.row.clone());
        for (j, field) in schema.iter().enumerate() {
            if let Some(input) = seed.columns.get(&field.name) {
                node.inputs.insert(format!("0.{j}"), input.clone());
            }
        }
        let row = self.emit(k, node, PersistMode::Auto)?.row;
        Ok(port(row, schema.clone()))
    }

    /// Compare the finished state with the type its readers were given.
    pub(super) fn settle(&mut self, local: &str, value: &Expr, given: &Schema) {
        let table = &self.map.tables[local];
        // Columns of an `extend` follow those of the spread.
        let extended =
            if let Extend { cols, .. } = value { cols.iter().map(|c| c.names.len()).sum() } else { 0 };
        let schema: Schema = table.schema[..table.schema.len() - extended]
            .iter()
            .filter(|field| !table.temp.contains(&field.name))
            .cloned()
            .collect();
        if *given != schema {
            self.settled = false;
            self.feedback.insert(local.into(), schema);
        }
    }
}
