//! A loop reads its own state, so the type of that state depends on itself.
//! Bind the whole graph with the types known so far, and start again when a
//! loop produced another one. A project without such a loop binds once.
use super::{Compiler, order::rank, ordered};
use crate::{Diagnostics, Index, Item, Map, Result, Schema, Set, index::Modules, invalid, key};

/// Each pass can widen a column once more or carry a type one state further.
const PASSES: usize = 64;

type Offsets = Map<String, usize>;

/// Returns the bound graph and the names whose declarations failed.
pub(super) fn bind<'a>(
    vfs: &crate::leaf::Sources<'_>,
    modules: &Modules,
    offsets: &Offsets,
    sql: &'a dyn crate::SqlLogicalValidator,
    index: impl Fn(&mut Diagnostics) -> Result<Index>,
    out: &mut Diagnostics,
    lint: bool,
) -> Result<(Compiler<'a>, Vec<String>)> {
    let mut idx = index(out)?;
    let mut feedback = Map::new();
    for _ in 0..PASSES {
        idx.check_functions()?;
        let mut c = start(idx, sql, feedback);
        c.rules = c.tune_rules(modules)?;
        // Declare external roots before resolving forward and cross-file references.
        for (file, items) in modules {
            for item in *items {
                if let Item::External(name, schema) = item
                    && let Err(e) = c.external(file, name, schema)
                {
                    out.error(file, offsets.get(&key(file, name)).copied().unwrap_or(0), "schema", e);
                }
            }
        }
        out.finish_phase()?;
        let mut failed = Vec::new();
        let mut errors = Vec::new();
        let mut files: Vec<_> = modules.iter().map(|(file, items)| (file.as_str(), *items)).collect();
        files.sort_by_key(|(file, _)| rank(file));
        for (file, item) in ordered(files, &c)? {
            vfs.ensure_current()?;
            let (name, result) = match item {
                Item::Let(b) => (&b.names[0], c.check_binding(file, b)),
                Item::Op(n, ..) => (n, c.operation(file, n).map(|_| ())),
                _ => continue,
            };
            if let Err(error) = result {
                if let Item::Let(b) = item {
                    failed.extend(b.names.iter().map(|n| key(file, n)));
                }
                errors.push((file, key(file, name), error));
                if !lint {
                    break;
                }
                // Failed recursion must not cause spurious cycles at later roots.
                c.active.clear();
            }
        }
        if c.settled {
            for (file, site, error) in errors {
                if !lint {
                    return Err(error);
                }
                out.error(file, offsets.get(&site).copied().unwrap_or_default(), "binding", error);
            }
            return Ok((c, failed));
        }
        // The first pass already reported what the index has to say.
        feedback = c.feedback;
        idx = index(&mut Diagnostics::default())?;
    }
    Err(invalid("the column types of a loop state change with every iteration"))
}

fn start(idx: Index, sql: &dyn crate::SqlLogicalValidator, feedback: Map<String, Schema>) -> Compiler<'_> {
    Compiler {
        idx,
        sql,
        feedback,
        settled: true,
        graph: Default::default(),
        map: Default::default(),
        sites: Vec::new(),
        rules: Vec::new(),
        persist: Default::default(),
        batch_limits: Map::new(),
        views: Map::new(),
        loop_spreads: Map::new(),
        loop_scalars: Map::new(),
        exports: Map::new(),
        annotation_sites: Map::new(),
        active: Set::new(),
        scopes: 0,
        actors: Default::default(),
        records: Map::new(),
        expansions: Default::default(),
        owners: Map::new(),
        origins: Map::new(),
        masks: Map::new(),
    }
}
