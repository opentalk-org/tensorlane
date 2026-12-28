//! Expand a macro in source order without growing the native call stack
//! for every intermediate function. Entries are scoped binding keys.
use crate::{Binding, Compiler, Expr, Item, PersistMode, Result, invalid, key, physical, split};

enum Step {
    Lower(String),
    Export(String),
    Apply(String),
}

impl Compiler<'_> {
    pub(crate) fn expand(&mut self, file: &str, full: &str, binding: &Binding) -> Result<()> {
        let mut pending = Vec::new();
        self.schedule_body(file, full, binding, &mut pending)?;
        while let Some(step) = pending.pop() {
            let site = match &step {
                Step::Lower(site) | Step::Export(site) | Step::Apply(site) => site,
            };
            let (scope, name) = split(site);
            let Item::Let(local) = self.idx.defs[site].clone() else {
                self.operation(scope, name)?;
                continue;
            };
            if matches!(step, Step::Export(_)) {
                self.export(scope, &local)?;
                self.check_extension(site, &local)?;
                self.table(site)?;
                continue;
            }
            if let Expr::Call(callee, _) = local.value.source()
                && let function = self.idx.resolve(scope, callee)
                && matches!(self.idx.defs.get(&function), Some(Item::Fn(..)))
                && !self.map.tables.contains_key(site)
            {
                pending.push(Step::Export(site.clone()));
                self.schedule_body(scope, &function, &local, &mut pending)?;
            } else if matches!(step, Step::Lower(_)) && !self.map.tables.contains_key(site) {
                pending.push(Step::Apply(site.clone()));
                self.demanded(scope, &local.value, &mut pending);
            } else {
                self.check_binding(scope, &local)?;
            }
        }
        self.export(file, binding)
    }

    // Macro substitution is lazy. A leaf consumes all its arguments, while
    // another macro can discard any of them. Only enqueue pending expressions
    // in the caller's scope when a value is actually needed.
    fn demanded(&self, file: &str, value: &Expr, pending: &mut Vec<Step>) {
        match value {
            Expr::Ref(name) => {
                let target = self.idx.resolve(file, name);
                let (owner, name) = split(&target);
                if name.starts_with("$arg") {
                    let symbol = key(owner, name.split('.').next().unwrap());
                    if !self.map.tables.contains_key(&symbol) {
                        pending.push(Step::Lower(symbol));
                    }
                }
            }
            Expr::Call(name, args) => {
                if matches!(self.idx.defs.get(&self.idx.resolve(file, name)), Some(Item::Fn(..))) {
                    return;
                }
                // Match the canonical keyword order used to assign input domains.
                let mut inputs: Vec<_> = args.args.iter().collect();
                inputs.sort_by_key(|(name, _)| name);
                for (_, arg) in inputs.into_iter().rev() {
                    self.demanded(file, arg, pending);
                }
            }
            Expr::List(values) | Expr::Tuple(values) => {
                for arg in values.iter().rev() {
                    self.demanded(file, arg, pending);
                }
            }
            Expr::Record(fields) => {
                for (_, arg) in fields.iter().rev() {
                    self.demanded(file, arg, pending);
                }
            }
            Expr::Version(source, _)
            | Expr::Project { source, .. }
            | Expr::Extend { source, .. }
            | Expr::Spread(source) => {
                self.demanded(file, source, pending);
            }
            _ => (),
        }
    }

    fn schedule_body(
        &mut self,
        file: &str,
        full: &str,
        binding: &Binding,
        pending: &mut Vec<Step>,
    ) -> Result<()> {
        if !binding.variants.is_empty() {
            return Err(invalid("typed alternatives require a record union result"));
        }
        self.bind_returns(file, full, binding)?;
        let scope = split(&self.exports[&key(file, &binding.names[0])]).0;
        let Item::Fn(_, _, body, ..) = &self.idx.defs[full] else { unreachable!() };
        // LIFO. Lower the body first and then each return expression in
        // declared order, including calls that have no intermediate let.
        for name in binding.names.iter().rev() {
            pending.push(Step::Lower(self.exports[&key(file, name)].clone()));
        }
        for (_, item) in crate::compiler::ordered([(scope, body.as_slice())], self)?.into_iter().rev() {
            let name = match item {
                Item::Let(b) => &b.names[0],
                Item::Op(n, ..) => n,
                _ => continue,
            };
            pending.push(Step::Lower(key(scope, name)));
        }
        Ok(())
    }

    fn export(&mut self, file: &str, binding: &Binding) -> Result<()> {
        for name in &binding.names {
            let output = key(file, name);
            let local = self.exports[&output].clone();
            let mut table = self.table(&local)?.clone();
            self.alias(&output, &local);
            self.copy_record(&output, &local);
            self.persist.copy_table(&local, &output);
            if binding.persist != PersistMode::Auto {
                let matches = self
                    .persist
                    .table_site
                    .get(&local)
                    .is_some_and(|&i| self.sites[i].persist == binding.persist);
                if !matches {
                    let idx = self.alias_site(file, name, table.row.node.clone(), binding.persist);
                    self.persist.table_site.insert(output.clone(), idx);
                }
                table.ephemeral = !binding.persist.durable();
            }
            // A module-level output carries the calls that produced its rows.
            if physical(file) == file
                && let Some(frames) = self.map.expansions.get(&table.row.node)
            {
                self.map.table_expansions.insert(output.clone(), frames.clone());
            }
            self.bind_table(output, table);
        }
        Ok(())
    }
}
