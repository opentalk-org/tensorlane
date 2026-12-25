//! Check macro bodies before expansion. Full typing needs concrete arguments,
//! but symbol resolution and non-recursion must hold even for uncalled macros.
use super::{Binding, Expr, Index, Item, Map, Result, Set, TypeSpec, invalid, names, runtime, split};

impl Index {
    pub(crate) fn check_argument(&self, file: &str, value: &Expr) -> Result<()> {
        Check { index: self, file, calls: Set::new() }.expr(&Set::new(), value)
    }

    pub fn check_functions(&self) -> Result<()> {
        let mut waiting = Map::new();
        let mut dependents: Map<String, Vec<String>> = Map::new();
        let mut ready = vec![];
        for (symbol, item) in &self.defs {
            let Item::Fn(_, params, body, output, _) = item else { continue };
            let mut checker = Check { index: self, file: split(symbol).0, calls: Set::new() };
            let params = params.iter().cloned().collect();
            checker.body(&params, body, None, Some(output)).map_err(|e| e.context(symbol))?;
            if checker.calls.is_empty() {
                ready.push(symbol.clone());
            } else {
                waiting.insert(symbol.clone(), checker.calls.len());
                for called in checker.calls {
                    dependents.entry(called).or_default().push(symbol.clone());
                }
            }
        }
        // Eliminate terminal callees iteratively to avoid compiler stack growth.
        while let Some(done) = ready.pop() {
            for parent in dependents.remove(&done).unwrap_or_default() {
                if let Some(count) = waiting.get_mut(&parent) {
                    *count -= 1;
                    if *count == 0 {
                        waiting.remove(&parent);
                        ready.push(parent);
                    }
                }
            }
        }
        if let Some(name) = waiting.keys().next() {
            return Err(invalid(format!("recursive fn dependency at {name}")));
        }
        Ok(())
    }
}

struct Check<'a> {
    index: &'a Index,
    file: &'a str,
    calls: Set<String>,
}

impl Check<'_> {
    fn body(
        &mut self,
        outer: &Set<String>,
        body: &[Item],
        until: Option<&Expr>,
        result: Option<&Expr>,
    ) -> Result<()> {
        let mut scope = outer.clone();
        scope.extend(body.iter().flat_map(names));
        for item in body {
            match item {
                Item::Let(binding) => self.binding(&scope, binding)?,
                Item::Op(_, value, ..) => self.expr(&scope, value)?,
                _ => return Err(invalid("unexpected declaration inside fn")),
            }
        }
        for e in until.into_iter().chain(result) {
            self.expr(&scope, e)?;
        }
        Ok(())
    }

    fn binding(&mut self, scope: &Set<String>, b: &Binding) -> Result<()> {
        if let Some(ty) = &b.ty {
            let mut t = ty.non_nullable();
            if let TypeSpec::List(elem) = t {
                t = elem.non_nullable();
            }
            if let TypeSpec::Named(name) = t {
                self.index.record(self.file, name)?;
            }
        }
        self.expr(scope, &b.value)
    }

    fn reference(&self, scope: &Set<String>, name: &str) -> Result<()> {
        let head = name.split('.').next().unwrap_or(name);
        if scope.contains(head) {
            return Ok(());
        }
        if name.contains('*') {
            let pattern = glob::Pattern::new(name).map_err(runtime)?;
            if self.index.symbols[self.file].keys().any(|key| pattern.matches(key)) {
                return Ok(());
            }
        }
        let full = self.index.resolve(self.file, name);
        if self.index.leaves.contains_key(&full) {
            return Ok(());
        }
        let mut prefix = full.as_str();
        while let Some((_, local)) = prefix.split_once(':') {
            if let Some(item) = self.index.defs.get(prefix)
                && !matches!(item, Item::Import { alias: Some(_), .. })
            {
                return Ok(());
            }
            if !local.contains('.') {
                break;
            }
            prefix = prefix.rsplit_once('.').unwrap().0;
        }
        Err(invalid(format!("undefined symbol {name}")))
    }

    fn expr(&mut self, scope: &Set<String>, e: &Expr) -> Result<()> {
        use Expr::{Binary, Call, Extend, List, Literal, Loop, Record, Ref, Spread, Sql, Tuple, Version};
        match e {
            Literal(_) => (),
            Ref(name) => self.reference(scope, name)?,
            Call(name, args) => {
                if !scope.contains(name)
                    && !matches!(name.as_str(), "secret" | "broadcast" | "latest" | "parquet" | "jsonl")
                {
                    let full = self.index.resolve(self.file, name);
                    match self.index.defs.get(&full) {
                        Some(Item::Fn(_, params, ..)) => {
                            if params.len() != args.plain()?.len() {
                                return Err(invalid(format!("wrong argument count for {name}")));
                            }
                            self.calls.insert(full);
                        }
                        Some(Item::Op(..)) => (),
                        _ if self.index.leaves.contains_key(&full) => (),
                        _ => return Err(invalid(format!("undefined operation {name}"))),
                    }
                }
                match &args.scope {
                    crate::syntax::Clause::GroupBy(keys, _) => {
                        for k in keys {
                            self.reference(scope, k)?;
                        }
                    }
                    crate::syntax::Clause::CogroupBy(components) => {
                        for k in components.iter().flatten() {
                            self.reference(scope, k)?;
                        }
                    }
                    _ => (),
                }
                for (_, v) in &args.args {
                    self.expr(scope, v)?;
                }
            }
            Sql(sql) => {
                for name in tl_syntax::sql_references(sql)? {
                    self.reference(scope, &name)?;
                }
            }
            Binary(left, _, right) => {
                self.expr(scope, left)?;
                self.expr(scope, right)?;
            }
            Spread(inner) | Version(inner, _) | Expr::Project { source: inner, .. } => {
                self.expr(scope, inner)?
            }
            Record(fields) => {
                for (_, v) in fields {
                    self.expr(scope, v)?;
                }
            }
            List(items) | Tuple(items) => {
                for v in items {
                    self.expr(scope, v)?;
                }
            }
            Extend { source, cols } => {
                self.expr(scope, source)?;
                for col in cols {
                    self.binding(scope, col)?;
                }
            }
            Loop { until, body, result, .. } => {
                self.body(scope, body, until.as_deref(), result.as_deref())?
            }
        }
        Ok(())
    }
}
