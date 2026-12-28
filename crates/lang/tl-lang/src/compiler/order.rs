//! Lower ready declarations in source order. A forward reference should not
//! recursively pull a later actor transition ahead of an earlier ready one.
use crate::{Compiler, Expr, Item, Map, Result, Set, invalid, key, names};
mod actors;

/// The place of a file among all files. Those of an upstream project come
/// first, whatever the names are: its calls of an actor precede those here.
pub(super) fn rank(file: &str) -> (Vec<(bool, &str)>, &str) {
    let (mut mounts, mut rest) = (Vec::new(), file);
    while rest.starts_with('@')
        && let Some((mount, inner)) = rest.split_once('/')
    {
        mounts.push((false, mount));
        rest = inner;
    }
    mounts.push((true, ""));
    (mounts, rest)
}

pub(crate) fn ordered<'a>(
    modules: impl IntoIterator<Item = (&'a str, &'a [Item])>,
    compiler: &Compiler<'_>,
) -> Result<Vec<(&'a str, &'a Item)>> {
    let idx = &compiler.idx;
    let mut items = Vec::new();
    let mut positions = Map::new();
    for (file, module) in modules {
        for item in module {
            if matches!(item, Item::Let(_) | Item::Op(..) | Item::Fn(..)) {
                for name in names(item) {
                    positions.insert(key(file, &name), items.len());
                }
                items.push((file, item));
            }
        }
    }
    let mut readers = vec![Vec::new(); items.len()];
    let mut partial = Set::new();
    for (i, &(file, item)) in items.iter().enumerate() {
        let mut refs = Set::new();
        dependencies(item, &mut refs);
        for name in refs {
            let full = idx.resolve(file, &name);
            let (path, local) = crate::split(&full);
            let symbol = match local.find('.') {
                Some(offset) => &full[..path.len() + 1 + offset],
                None => &full,
            };
            if let Some(&j) = positions.get(symbol)
                && i != j
                && !compiler.map.tables.contains_key(symbol)
            {
                readers[j].push(i);
            }
        }
        if match item {
            Item::Fn(..) => true,
            Item::Let(b) => match &b.value {
                Expr::Extend { .. } | Expr::Project { .. } | Expr::Loop { .. } => true,
                Expr::Call(n, _) => matches!(idx.defs.get(&idx.resolve(file, n)), Some(Item::Fn(..))),
                _ => false,
            },
            _ => false,
        } {
            partial.insert(i);
        }
    }
    let calls = items.iter().map(|&(file, item)| match item {
        Item::Let(b) => (file, actors::called(idx, file, |refs| collect(&b.value, refs))),
        _ => (file, Set::new()),
    });
    actors::chain(&mut readers, calls);
    let order = schedule(&readers, partial).map_err(|at| {
        let (file, item) = items[at];
        invalid(format!("dependency cycle at {}", key(file, &names(item)[0])))
    })?;
    Ok(order.into_iter().map(|i| items[i]).collect())
}

// A projection may be needed before its table is complete. Walk only the
// columns feeding that projection, so unrelated fields can depend on it.
pub(super) fn columns(
    compiler: &Compiler<'_>,
    table: &str,
    cols: &[crate::Binding],
    requested: Option<&str>,
) -> Result<Vec<(String, crate::Binding)>> {
    let mut fields = Map::new();
    let mut pending = std::collections::VecDeque::new();
    for col in cols {
        for name in &col.names {
            if fields.insert(name.as_str(), col).is_some() {
                return Err(invalid(format!("duplicate column {table}.{name}")));
            }
        }
        if requested.is_none_or(|name| col.names.iter().any(|n| n == name)) {
            pending.push_back((table.to_owned(), col));
        }
    }
    if pending.is_empty()
        && let Some(name) = requested
    {
        return Err(invalid(format!("undefined column {table}.{name}")));
    }

    // Follow qualified references across extensions without descending
    // through Compiler::column recursively. Keep tuple outputs together.
    // Seed every declared target before adding any newly discovered dependency.
    let mut work = Vec::new();
    let mut positions = Map::new();
    let mut edges = Vec::new();
    while let Some((owner, col)) = pending.pop_front() {
        let target = format!("{owner}.{}", col.names[0]);
        if positions.contains_key(&target)
            || compiler.map.tables.get(&owner).is_some_and(|t| t.columns.contains_key(&col.names[0]))
        {
            continue;
        }
        let i = work.len();
        positions.insert(target, i);
        let mut refs = Set::new();
        collect(&col.value, &mut refs);
        for name in refs {
            let full = compiler.idx.resolve(crate::split(&owner).0, &name);
            let Some((base, field)) = full.rsplit_once('.') else { continue };
            if !base.contains(':') {
                continue;
            }
            let dependency = if base == table {
                fields.get(field).copied()
            } else if let Some(Item::Let(crate::Binding { value: Expr::Extend { cols, .. }, .. })) =
                compiler.idx.defs.get(base)
            {
                cols.iter().find(|c| c.names.iter().any(|n| n == field))
            } else {
                None
            };
            if let Some(dep) = dependency {
                edges.push((format!("{base}.{}", dep.names[0]), i));
                pending.push_back((base.to_owned(), dep));
            }
        }
        work.push((owner, col));
    }
    let mut readers = vec![Vec::new(); work.len()];
    for (name, i) in edges {
        if let Some(&j) = positions.get(&name) {
            readers[j].push(i);
        }
    }
    // Without a requested column, the work starts with the declared ones.
    let declared = if requested.is_none() { cols.len() } else { 0 };
    let calls = work.iter().take(declared).filter(|(owner, _)| owner == table).map(|(owner, col)| {
        let file = crate::split(owner).0;
        (file, actors::called(&compiler.idx, file, |refs| collect(&col.value, refs)))
    });
    actors::chain(&mut readers, calls);
    let order = schedule(&readers, Set::new()).map_err(|at| {
        let (table, col) = &work[at];
        invalid(format!("column cycle at {table}.{}", col.names[0]))
    })?;
    Ok(order.into_iter().map(|i| (work[i].0.clone(), work[i].1.clone())).collect())
}

fn schedule(readers: &[Vec<usize>], mut partial: Set<usize>) -> std::result::Result<Vec<usize>, usize> {
    let mut waiting = vec![0; readers.len()];
    for &i in readers.iter().flatten() {
        waiting[i] += 1;
    }
    let mut ready: Set<_> = (0..readers.len()).filter(|&i| waiting[i] == 0).collect();
    let mut ordered = Vec::with_capacity(readers.len());
    while ordered.len() < readers.len() {
        // A table cycle can be acyclic at column granularity. Macros
        // can also ignore an argument. Try partial definitions first and
        // let the column resolver diagnose cycles inside them.
        let Some(i) = ready.pop_first().or_else(|| partial.pop_first()) else {
            return Err(waiting.iter().position(|&n| n > 0).unwrap());
        };
        partial.remove(&i);
        waiting[i] = 0;
        ordered.push(i);
        for &j in &readers[i] {
            if waiting[j] == 0 {
                continue;
            }
            waiting[j] -= 1;
            if waiting[j] == 0 {
                ready.insert(j);
            }
        }
    }
    Ok(ordered)
}

fn dependencies(item: &Item, refs: &mut Set<String>) {
    match item {
        Item::Let(b) => collect(&b.value, refs),
        Item::Op(_, value, ..) => collect(value, refs),
        Item::Fn(_, params, body, result, _) => {
            let mut used = Set::new();
            collect(result, &mut used);
            for item in body {
                dependencies(item, &mut used);
            }
            free_names(params.iter().cloned(), body, used, refs);
        }
        _ => (),
    }
}

fn free_names(
    params: impl Iterator<Item = String>,
    body: &[Item],
    used: Set<String>,
    refs: &mut Set<String>,
) {
    let locals: Set<_> = params.chain(body.iter().flat_map(names)).collect();
    refs.extend(used.into_iter().filter(|n| !locals.contains(n.split('.').next().unwrap())));
}

fn collect(expr: &Expr, refs: &mut Set<String>) {
    use Expr::*;
    match expr {
        Literal(_) => (),
        Ref(name) => {
            refs.insert(name.clone());
        }
        Call(name, args) => {
            use crate::syntax::Clause;
            refs.insert(name.clone());
            match &args.scope {
                Clause::GroupBy(keys, _) => refs.extend(keys.iter().cloned()),
                Clause::CogroupBy(chains) => refs.extend(chains.iter().flatten().cloned()),
                _ => (),
            }
            for (_, arg) in &args.args {
                collect(arg, refs);
            }
        }
        Binary(left, _, right) => {
            collect(left, refs);
            collect(right, refs);
        }
        List(items) | Tuple(items) => {
            for item in items {
                collect(item, refs);
            }
        }
        Record(fields) => {
            for (_, field) in fields {
                collect(field, refs);
            }
        }
        Spread(e) | Version(e, _) | Project { source: e, .. } => collect(e, refs),
        Extend { source, cols } => {
            collect(source, refs);
            for col in cols {
                collect(&col.value, refs);
            }
        }
        Loop { until, body, result, .. } => {
            let mut used = Set::new();
            for item in body {
                dependencies(item, &mut used);
            }
            for e in until.iter().chain(result) {
                collect(e, &mut used);
            }
            free_names(std::iter::empty(), body, used, refs);
        }
        // SQL lowering owns diagnostics for malformed interpolations.
        Sql(sql) => {
            if let Ok(names) = tl_syntax::sql_references(sql) {
                refs.extend(names);
            }
        }
    }
}
