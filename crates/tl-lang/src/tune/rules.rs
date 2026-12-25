//! Resolve selectors and constants once. A fixed batch must be sized before
//! hashing, while physical hints can be merged after sharing identical nodes.
use super::{Authors, Compiler, Index, Item, Modules, Result, Set, TuneHints, invalid, split, value_for};
use crate::{Expr, physical};

pub(crate) struct Rule {
    pub(super) author: String,
    pub(super) target: String,
    pub(super) hints: TuneHints,
}

impl Rule {
    pub(crate) fn promotes_durable(&self) -> bool {
        self.hints.get("persist").is_some_and(|v| v != "temp")
    }

    pub(super) fn level(&self, idx: &Index, file: &str, op: &str) -> Option<u8> {
        if op.is_empty() {
            return None;
        }
        let (origin, local) = split(&self.target);
        if local == "*" && origin == file {
            return Some(0);
        }
        let matches = (origin == file && local == op) || idx.resolve(file, op) == self.target;
        matches.then_some(1)
    }

    pub(super) fn add(&self, authors: &mut Authors, level: u8, value: &str) {
        let priority = level + if split(&self.target).0 == self.author { 0 } else { 3 };
        if authors.get(&self.author).is_none_or(|(rank, _)| priority >= *rank) {
            authors.insert(self.author.clone(), (priority, value.into()));
        }
    }
}

impl Compiler<'_> {
    pub fn tune_rules(&self, modules: &Modules) -> Result<Vec<Rule>> {
        let mut rules = vec![];
        for (author, items) in modules {
            for item in *items {
                let Item::Tune(targets, pairs) = item else { continue };
                let mut hints = TuneHints::new();
                for (key, expr) in pairs {
                    let value = self
                        .literal(author, expr)
                        .map_err(|e| invalid(format!("{author}: tune {key} requires a constant: {e}")))?;
                    hints.insert(key.clone(), value_for(key, &value)?);
                }
                if hints.is_empty() {
                    return Err(invalid("empty tune statement"));
                }
                for selector in targets {
                    let targets = scopes(&self.idx, author, selector)?;
                    rules.extend(targets.into_iter().map(|target| Rule {
                        author: author.clone(),
                        target,
                        hints: hints.clone(),
                    }));
                }
            }
        }
        Ok(rules)
    }

    pub fn window_size(&mut self, binding: &str, op: &str, default: u32) -> Result<u32> {
        let mut authors = Authors::new();
        let file = physical(split(binding).0);
        for i in 0..self.rules.len() {
            let rule = &self.rules[i];
            if !rule.hints.contains_key("batch") {
                continue;
            }
            let level = match rule.level(&self.idx, file, op) {
                Some(level) => level,
                None if self.exposes(rule.target.clone(), binding)? => 2,
                None => continue,
            };
            let rule = &self.rules[i];
            rule.add(&mut authors, level, &rule.hints["batch"]);
        }
        if authors.is_empty() {
            return Ok(default);
        }
        decide(&self.idx, &authors, "batch")?.parse().map_err(|_| invalid("invalid batch width"))
    }

    // Follow source bindings, never node IDs. Two identical windows can receive
    // different overrides and must remain distinct until both widths are known.
    fn exposes(&mut self, mut target: String, binding: &str) -> Result<bool> {
        let mut seen = Set::new();
        while target != binding {
            if !seen.insert(target.clone()) {
                return Ok(false);
            }
            if let Some(local) = self.exports.get(&target) {
                target = local.clone();
                continue;
            }
            let Some(Item::Let(b)) = self.idx.defs.get(&target) else { return Ok(false) };
            let file = split(&target).0;
            match b.value.producer() {
                Expr::Ref(name) => target = self.idx.resolve(file, name),
                Expr::Call(name, _) => {
                    let full = self.idx.resolve(file, name);
                    if !matches!(self.idx.defs.get(&full), Some(Item::Fn(..))) {
                        // All destructured ports belong to the same worker call.
                        return Ok(b.names.len() > 1 && crate::key(file, &b.names[0]) == binding);
                    }
                    self.bind_returns(file, &full, &b.clone())?;
                    target = self.exports[&target].clone();
                }
                _ => return Ok(false),
            }
        }
        Ok(true)
    }
}

fn scopes(idx: &Index, author: &str, selector: &str) -> Result<Set<String>> {
    let mut pending = vec![(author.to_owned(), selector.to_owned())];
    let mut seen = Set::new();
    let mut found = Set::new();
    while let Some((file, local)) = pending.pop() {
        if !seen.insert((file.clone(), local.clone())) {
            continue;
        }
        let mut imported = false;
        if local != "*" {
            let parts = local.split('.').collect::<Vec<_>>();
            for (ns, source) in idx.imported.get(&file).into_iter().flatten() {
                if ns.starts_with(':') {
                    continue;
                }
                let n = ns.split('.').count();
                if parts.len() < n
                    || !ns.split('.').zip(&parts).all(|(item, pattern)| *pattern == "*" || item == *pattern)
                {
                    continue;
                }
                let tail = if parts.len() > n {
                    parts[n..].join(".")
                } else if local.ends_with(".*") {
                    "*".into()
                } else {
                    continue;
                };
                pending.push((source.clone(), tail));
                imported = true;
            }
        }
        if !imported {
            let target = idx.resolve(&file, &local);
            if idx.readonly.iter().any(|prefix| target.starts_with(prefix) && !author.starts_with(prefix)) {
                return Err(invalid(format!("read-only tune target {selector}")));
            }
            found.insert(target);
        }
    }
    if found.is_empty() {
        return Err(invalid(format!("unresolved tune target {selector}")));
    }
    Ok(found)
}

fn imports(idx: &Index, author: &str, child: &str) -> bool {
    let mut stack = vec![author];
    let mut seen = Set::new();
    while let Some(file) = stack.pop() {
        if !seen.insert(file) {
            continue;
        }
        if file == child {
            return true;
        }
        if let Some(edges) = idx.imported.get(file) {
            stack.extend(edges.values().map(String::as_str));
        }
    }
    false
}

pub(super) fn decide(idx: &Index, authors: &Authors, key: &str) -> Result<String> {
    // Resolve only after all callers have contributed. A common outer caller
    // can disambiguate sibling overrides independently for each hint key.
    let mut winner = None;
    for (author, (_, value)) in authors {
        if authors
            .keys()
            .any(|other| other != author && imports(idx, other, author) && !imports(idx, author, other))
        {
            continue;
        }
        if winner.is_some_and(|previous| previous != value) {
            return Err(invalid(format!(
                "conflicting tune {key}: {}",
                authors.keys().cloned().collect::<Vec<_>>().join(", ")
            )));
        }
        winner = Some(value);
    }
    winner.cloned().ok_or_else(|| invalid("cyclic tune overrides"))
}
