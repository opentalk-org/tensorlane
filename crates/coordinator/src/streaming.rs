//! Planning streaming calls and feedback loops (design §3.4, §3.5, §3.10): call keys known
//! before the run, DDP group sizes, loops as one node, and the plans rejected up front.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use fg_core::{Error, Hasher, Key, Result};
use fg_graph::{GraphIndex, InputKind};
use fg_protocol::{ArgValue, CallPlan, LoopPlan, NodeKind, NodeSpec, Shape, TableSource};

pub(crate) struct StreamingPlan {
    pub calls: BTreeMap<String, CallPlan>,
    pub loops: Vec<LoopPlan>,
    /// (table, column or "" for its rows, identity, `code_key`) of what this job's listed
    /// nodes write.
    pub identities: Vec<(String, String, Key, Key)>,
}

pub(crate) struct Inputs<'p> {
    pub listed: &'p BTreeSet<String>,
    pub live_tables: &'p BTreeSet<String>,
    /// Versions of unlisted inputs and live tables at job start.
    pub versions: &'p BTreeMap<String, u64>,
    /// Identities of unlisted inputs that earlier jobs' listed nodes wrote and nothing
    /// changed since, as `identities` of those jobs' plans recorded them.
    pub recorded: &'p BTreeMap<String, BTreeMap<String, Key>>,
    /// Tables with writers that other scripts defined.
    pub foreign: &'p BTreeSet<String>,
    /// `limit=`: what each listed node computes from a sample is another identity.
    pub limit: Option<u64>,
}

/// `count` of the worker serving an op (1 on the implicit default worker).
fn worker_count(index: &GraphIndex<'_>, op: &str) -> u32 {
    index
        .spec
        .workers
        .iter()
        .find(|w| w.ops.iter().any(|o| o == op))
        .map(|w| w.count.max(1))
        .unwrap_or(1)
}

/// The group size of a streaming op without `by=` or an actor (part of its key, design §1
/// rule 5). A `store=False` op runs inside its reader, whatever worker serves it fused: it is
/// one call.
pub(crate) fn ranks(index: &GraphIndex<'_>, node: &NodeSpec) -> u32 {
    match &node.kind {
        NodeKind::Call { op, shape, .. }
            if matches!(shape, Shape::Stream | Shape::Reduce | Shape::Actor)
                && index
                    .op(op)
                    .is_ok_and(|o| o.options.by.is_none() && o.options.store) =>
        {
            worker_count(index, op)
        }
        _ => 1,
    }
}

/// A node's own definition, without what it reads: its call site (op key and constant
/// arguments), SQL or projected type. Rows a node committed are current while it stays.
pub(crate) fn code_key(index: &GraphIndex<'_>, node: &NodeSpec) -> Key {
    let mut h = Hasher::new("fg-code");
    definition(&mut h, index, node, None);
    h.finish()
}

/// Hash a node's definition into `h`; `ranks`: also its group size, and for a view that
/// reads an external table without a snapshot, a fresh id (an identity, not code).
fn definition(h: &mut Hasher, index: &GraphIndex<'_>, node: &NodeSpec, ranks: Option<u32>) {
    match &node.kind {
        NodeKind::Call {
            key_base,
            shape,
            op,
            ..
        } => {
            h.raw(&key_base.0);
            if let Some(r) = ranks {
                h.field(&r.to_le_bytes());
            }
            // An actor's key base names its log only (design §3.11).
            if *shape == Shape::Actor
                && let Ok(o) = index.op(op)
            {
                h.raw(&o.op_key.0);
            }
        }
        NodeKind::View { sql, params, .. } => {
            h.field(fg_store::sql::normalized_sql(sql).as_bytes());
            h.field(serde_json::to_string(params).unwrap_or_default().as_bytes());
            if ranks.is_some() && fg_store::sql::reads_unversioned(sql) {
                h.field(fg_core::new_call_id().as_bytes());
            }
        }
        NodeKind::Of {
            type_name, fields, ..
        } => {
            h.field(type_name.as_bytes());
            h.field(serde_json::to_string(fields).unwrap_or_default().as_bytes());
        }
        NodeKind::Graph { key, .. } => {
            h.raw(&key.0);
        }
    }
}

struct Identities<'a, 'p> {
    index: &'p GraphIndex<'a>,
    inputs: &'p Inputs<'p>,
    loops: &'p [LoopPlan],
    nodes: HashMap<String, Key>,
    visiting: HashSet<String>,
}

impl Identities<'_, '_> {
    fn self_key(&self, node: &NodeSpec) -> Key {
        let mut h = Hasher::new("fg-self");
        if let Some(l) = self.inputs.limit {
            h.field(b"limit").field(&l.to_le_bytes());
        }
        definition(&mut h, self.index, node, Some(ranks(self.index, node)));
        h.finish()
    }

    /// Identity of the rows of a table with writers when this job runs every one of them:
    /// their identities in rank order.
    fn writers_key(&mut self, table: &str) -> Option<Key> {
        let mut producers = self.index.producers(table);
        producers.sort_by_key(|p| self.index.writer_of(&p.id).map(|(_, r)| r));
        if producers.is_empty() || !producers.iter().all(|p| self.inputs.listed.contains(&p.id)) {
            return None;
        }
        let mut h = Hasher::new("fg-writers");
        for p in producers {
            let id = self.node(&p.id.clone());
            h.raw(&id.0);
        }
        Some(h.finish())
    }

    /// Identity of a table as read by a listed node: a table computed in this job by its
    /// producer's identity and those of its listed columns; an unlisted one the same way
    /// when its rows and columns are still what a succeeded run of those nodes wrote
    /// (`recorded`), else, like a live editable table, by its version at job start.
    /// `columns`: only these columns (a per-row read), else every listed column.
    fn table(&mut self, table: &str, columns: Option<&[String]>) -> Key {
        let mut h = Hasher::new("fg-table");
        let recorded = self.inputs.recorded.get(table);
        let producers = self.index.producers(table);
        let listed_producer = match producers.as_slice() {
            [p] if self.inputs.listed.contains(&p.id) => Some(*p),
            _ => None,
        };
        // A table with writers is read as its writers' rows, like one producer's, when this
        // graph defines all of them; one that holds rows of other scripts' writers too is
        // read by its version, with the identities of the writers this job runs.
        let writers = matches!(
            self.index.table(table).map(|s| &s.source),
            Ok(TableSource::Writers { .. })
        );
        let foreign = self.inputs.foreign.contains(table);
        if writers && foreign {
            for p in producers
                .iter()
                .filter(|p| self.inputs.listed.contains(&p.id))
            {
                let id = self.node(&p.id.clone());
                h.field(b"writer").raw(&id.0);
            }
        }
        let all_listed = writers && !foreign && self.writers_key(table).is_some();
        match (listed_producer, recorded.and_then(|r| r.get(""))) {
            _ if all_listed => {
                let id = self.writers_key(table).expect("every writer listed");
                h.field(b"node").raw(&id.0);
            }
            (Some(p), _) if !writers => {
                let id = self.node(&p.id.clone());
                h.field(b"node").raw(&id.0);
            }
            (_, Some(id)) if !writers || !foreign => {
                h.field(b"node").raw(&id.0);
            }
            _ => {
                let v = self.inputs.versions.get(table).copied().unwrap_or(0);
                let kind: &[u8] = if self.inputs.live_tables.contains(table) {
                    b"live"
                } else {
                    b"version"
                };
                h.field(kind)
                    .field(table.as_bytes())
                    .field(&v.to_le_bytes());
                // A root `limit=` caps is its first rows only.
                if let Some(l) = self
                    .inputs
                    .limit
                    .filter(|_| self.inputs.live_tables.contains(table))
                {
                    h.field(b"limit").field(&l.to_le_bytes());
                }
            }
        }
        if let Ok(spec) = self.index.table(table) {
            let cols: Vec<(String, Option<Key>, String)> = spec
                .columns
                .iter()
                .filter(|c| columns.is_none_or(|cs| cs.contains(&c.name)))
                .filter_map(|c| {
                    let id = match self.inputs.listed.contains(&c.node) {
                        true => None,
                        false => Some(*recorded?.get(&c.name)?),
                    };
                    Some((c.name.clone(), id, c.node.clone()))
                })
                .collect();
            for (name, id, node) in cols {
                let id = id.unwrap_or_else(|| self.node(&node));
                // An unnamed column is named by its node id, which depends on definition
                // order in the client; its node's identity names it instead.
                if !name.starts_with('~') {
                    h.field(name.as_bytes());
                }
                h.raw(&id.0);
            }
        }
        h.finish()
    }

    fn node(&mut self, id: &str) -> Key {
        if let Some(k) = self.nodes.get(id) {
            return *k;
        }
        let Ok(node) = self.index.node(id) else {
            return Key::of(id.as_bytes());
        };
        // A column taking a Value computed from its own table reaches itself through that
        // table (`own_table_values`): inside the cycle it is named by its id.
        if !self.visiting.insert(id.to_string()) {
            return Key::of(id.as_bytes());
        }
        let key = if let Some(l) = self.loops.iter().find(|l| l.nodes.contains(id)) {
            let mut h = Hasher::new("fg-in-loop");
            h.raw(&l.key.0).raw(&self.self_key(node).0);
            h.finish()
        } else {
            let mut h = Hasher::new("fg-node");
            h.raw(&self.self_key(node).0);
            for t in self.index.inputs(node) {
                let columns = match t.kind {
                    InputKind::Value => continue,
                    InputKind::Rows => Some(t.columns.as_slice()),
                    _ => None,
                };
                let k = self.table(&t.table, columns);
                h.field(t.table.as_bytes()).raw(&k.0);
            }
            if let NodeKind::Call { args, .. } = &node.kind {
                for a in args {
                    if let ArgValue::Value { node: v } = &a.value {
                        let k = self.node(v);
                        h.field(a.param.as_bytes()).raw(&k.0);
                    }
                }
            }
            h.finish()
        };
        self.visiting.remove(id);
        self.nodes.insert(id.to_string(), key);
        key
    }

    /// hash(the loop's own keys, identities of its inputs from outside the loop).
    fn loop_key(&mut self, nodes: &BTreeSet<String>) -> Key {
        let mut own: Vec<Key> = Vec::new();
        let mut outside: BTreeMap<String, Key> = BTreeMap::new();
        for id in nodes {
            let Ok(node) = self.index.node(id) else {
                continue;
            };
            if !passes_through(node) {
                own.push(self.self_key(node));
            }
            for d in self.index.deps(node) {
                if nodes.contains(d) {
                    continue;
                }
                let k = self.node(d);
                outside.insert(format!("node:{d}"), k);
            }
            for t in self.index.inputs(node) {
                let producers = self.index.producers(&t.table);
                let internal = producers.iter().any(|p| nodes.contains(&p.id));
                if !internal && producers.is_empty() {
                    let k = self.table(&t.table, Some(&[]));
                    outside.insert(format!("table:{}", t.table), k);
                }
            }
        }
        own.sort();
        let mut h = Hasher::new("fg-loop");
        for k in own {
            h.raw(&k.0);
        }
        let mut outside: Vec<Key> = outside.into_values().collect();
        outside.sort();
        for k in outside {
            h.raw(&k.0);
        }
        h.finish()
    }
}

/// A view that is its input unchanged (`SELECT * FROM t`): a loop closed through it by name
/// is the loop closed by a reference to `t` (design §3.10), so it adds nothing to the key.
fn passes_through(node: &NodeSpec) -> bool {
    match &node.kind {
        NodeKind::View { sql, params, .. } => {
            params.is_empty()
                && fg_store::sql::ref_shape(sql)
                    .is_some_and(|r| r.columns.is_none() && r.filter.is_none())
        }
        _ => false,
    }
}

fn describe(index: &GraphIndex<'_>, node: &NodeSpec) -> String {
    match &node.kind {
        NodeKind::Call { op, .. } => format!("op {op:?}"),
        NodeKind::View { .. } => format!(
            "view {:?}",
            index.table_of(&node.id).unwrap_or(node.id.as_str())
        ),
        NodeKind::Of { type_name, .. } => format!("of({type_name})"),
        NodeKind::Graph { name, .. } => format!("graph {name:?}"),
    }
}

/// Why a node cannot start before its inputs are complete, if it must wait.
fn waits(index: &GraphIndex<'_>, node: &NodeSpec, live: &dyn Fn(&str) -> bool) -> Option<String> {
    match &node.kind {
        NodeKind::Call { shape, args, .. } => {
            if *shape == Shape::Reduce {
                return Some("an N→1 op reads its whole input".into());
            }
            for a in args {
                match &a.value {
                    ArgValue::Value { node: v } if index.node(v).is_ok() => {
                        let producer = index.node(v).unwrap();
                        if live(&producer.id) {
                            return Some(format!(
                                "argument {:?} is a Value of a call that has to return first",
                                a.param
                            ));
                        }
                    }
                    ArgValue::Stream { table, .. }
                        if matches!(shape, Shape::RowStream | Shape::ExpandStream)
                            && live(table) =>
                    {
                        return Some(format!(
                            "a per-row op reads stream {:?} in full for each row",
                            a.param
                        ));
                    }
                    _ => {}
                }
            }
            None
        }
        NodeKind::View {
            sql,
            params,
            inputs,
            ..
        } => {
            let live_inputs: BTreeSet<String> =
                inputs.iter().filter(|t| live(t)).cloned().collect();
            let params = fg_store::sql::Params::Named(params.clone().into_iter().collect());
            let shape = fg_store::sql::bind(sql, &params)
                .and_then(|s| fg_store::sql::rewrite_versions(&s))
                .and_then(|(s, _)| {
                    fg_store::sql::classify(
                        &s,
                        &live_inputs,
                        &|a, b| index.derives_from(a, b),
                        &|_| false,
                    )
                });
            match shape {
                Ok(fg_store::sql::ViewShape::SetBased { reason }) => {
                    let live: Vec<String> = live_inputs.iter().map(|t| format!("{t:?}")).collect();
                    Some(format!(
                        "set-based SQL ({reason}) needs complete inputs, and {} live",
                        match live.len() {
                            1 => format!("{} is", live[0]),
                            _ => format!("{} are", live.join(", ")),
                        }
                    ))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

/// A column's cells wait for its Values (arguments and `init`), and its table sends rows to
/// readers once their cells are computed: a Value computed in this job from that table
/// would wait forever.
fn own_table_values(index: &GraphIndex<'_>, listed: &BTreeSet<String>, id: &str) -> Result<()> {
    let Some((table, _)) = index.column_of(id) else {
        return Ok(());
    };
    let node = index.node(id)?;
    let NodeKind::Call { args, .. } = &node.kind else {
        return Ok(());
    };
    let mut values: Vec<(String, &str)> = args
        .iter()
        .filter_map(|a| match &a.value {
            ArgValue::Value { node } => Some((format!("argument {:?}", a.param), node.as_str())),
            _ => None,
        })
        .collect();
    if let Some(op) = index.op_of(node) {
        values.extend(
            op.init_values
                .iter()
                .map(|v| (format!("init {:?}", v.param), v.node.as_str())),
        );
    }
    for (what, v) in values {
        if listed.contains(v) && reads_live(index, listed, v, table, &mut BTreeSet::new()) {
            let producer = index.node(v)?;
            return Err(Error::Planning(format!(
                "{} ({what}) waits for the Value of {}, which is computed from table {table:?} in the same job, while {table:?} waits for that column: run {} in an earlier job, or compute the column on another table",
                describe(index, node),
                describe(index, producer),
                describe(index, producer),
            )));
        }
    }
    Ok(())
}

/// Whether `id` reads `table` in this job, directly or through listed nodes.
fn reads_live(
    index: &GraphIndex<'_>,
    listed: &BTreeSet<String>,
    id: &str,
    table: &str,
    seen: &mut BTreeSet<String>,
) -> bool {
    if !seen.insert(id.to_string()) {
        return false;
    }
    let Ok(node) = index.node(id) else {
        return false;
    };
    index.inputs(node).iter().any(|i| {
        i.table == table
            || index
                .producers(&i.table)
                .iter()
                .any(|p| listed.contains(&p.id) && reads_live(index, listed, &p.id, table, seen))
    })
}

/// Why a node that waits for complete input in a continuous job cannot instead run again at
/// each settled version of its live inputs; `None` when it can. That is a stored set-based
/// view outside loops whose live inputs are all editable tables read live (the execution
/// feature's `view::followed`).
fn not_followed(
    index: &GraphIndex<'_>,
    node: &NodeSpec,
    in_loop: bool,
    live_tables: &BTreeSet<String>,
    live: &dyn Fn(&str) -> bool,
) -> Option<String> {
    let NodeKind::View { inputs, .. } = &node.kind else {
        return Some(String::new());
    };
    if in_loop {
        return Some(String::new());
    }
    if !index.stores(node) {
        return Some(", and with store=False no version of it is kept up to date".into());
    }
    let other: Vec<String> = inputs
        .iter()
        .filter(|t| live(t) && !live_tables.contains(*t))
        .map(|t| format!("{t:?}"))
        .collect();
    let kept = "a continuous job keeps a view up to date over editable tables only";
    match other.as_slice() {
        [] => None,
        [one] => Some(format!(", and {one} is not an editable table ({kept})")),
        _ => Some(format!(
            ", and {} are not editable tables ({kept})",
            other.join(", ")
        )),
    }
}

/// Plans rejected before anything runs: waits inside loops, waits downstream of followed
/// nodes in a continuous job, and diamonds through an unlisted per-row node.
pub(crate) fn check(
    index: &GraphIndex<'_>,
    listed: &BTreeSet<String>,
    live_tables: &BTreeSet<String>,
    follow: bool,
) -> Result<()> {
    let loops_nodes: Vec<BTreeSet<String>> = index
        .loops()
        .into_iter()
        .filter(|l| l.iter().any(|n| listed.contains(n)))
        .collect();

    // A node is live for its readers when it runs in this job; a table when its producer
    // runs in this job, it is a listed editable table, or a growing system table followed.
    let produced_live = |t: &str| {
        live_tables.contains(t)
            || (follow && fg_store::system::APPENDED_TABLES.contains(&t))
            || index.producers(t).iter().any(|p| listed.contains(&p.id))
    };
    let live = |name: &str| listed.contains(name) || produced_live(name);

    for l in &loops_nodes {
        let in_loop = |name: &str| {
            l.contains(name) || index.producers(name).iter().any(|p| l.contains(&p.id))
        };
        for id in l {
            let node = index.node(id)?;
            if let NodeKind::Call {
                shape: Shape::RowStream,
                args,
                ..
            } = &node.kind
                && let Some((own, _)) = index.column_of(id)
                && let Some(a) = args
                    .iter()
                    .find(|a| matches!(&a.value, ArgValue::Stream { table, .. } if table == own))
            {
                return Err(Error::Planning(format!(
                    "{} reads its own table {own:?} live as stream {:?} inside a feedback loop, so each cell would wait for itself; compute it on another table",
                    describe(index, node),
                    a.param
                )));
            }
            if let Some(reason) = waits(index, node, &in_loop)
                && !reason.starts_with("a per-row op reads stream")
            {
                return Err(Error::Planning(format!(
                    "{} is inside a feedback loop and would wait forever: {reason}",
                    describe(index, node)
                )));
            }
        }
    }

    for id in listed {
        own_table_values(index, listed, id)?;
    }

    for id in listed {
        let node = index.node(id)?;
        let loop_of = loops_nodes.iter().find(|l| l.contains(id));
        let outside_live = |name: &str| {
            let in_same_loop = loop_of.is_some_and(|l| {
                l.contains(name) || index.producers(name).iter().any(|p| l.contains(&p.id))
            });
            !in_same_loop && live(name)
        };
        if follow
            && let Some(reason) = waits(index, node, &outside_live)
            && let Some(why) = not_followed(index, node, loop_of.is_some(), live_tables, &live)
        {
            return Err(Error::Planning(format!(
                "{} waits for complete input downstream of a followed node in a continuous job: {reason}{why}; run it in a batch run (without follow=True)",
                describe(index, node)
            )));
        }
        // A listed node reading a live table both directly and through an unlisted per-row
        // node would mix live rows with stale ones (design §3.4).
        let direct: BTreeSet<String> = index
            .inputs(node)
            .into_iter()
            .map(|i| i.table)
            .filter(|t| produced_live(t))
            .collect();
        for d in index.deps(node) {
            if listed.contains(d) {
                continue;
            }
            let middle = index.node(d)?;
            let NodeKind::Call {
                shape, row_table, ..
            } = &middle.kind
            else {
                continue;
            };
            if shape.is_per_row()
                && let Some(t) = row_table
                && direct.contains(t)
                && index.stores(middle)
            {
                return Err(Error::Planning(format!(
                    "{} reads {t:?} both directly and through {}, which is not listed: list it too",
                    describe(index, node),
                    describe(index, middle)
                )));
            }
        }
    }

    Ok(())
}

pub(crate) fn plan(index: &GraphIndex<'_>, inputs: &Inputs<'_>) -> Result<StreamingPlan> {
    let listed = inputs.listed;
    let loops_nodes: Vec<BTreeSet<String>> = index
        .loops()
        .into_iter()
        .filter(|l| l.iter().any(|n| listed.contains(n)))
        .collect();
    let mut ids = Identities {
        index,
        inputs,
        loops: &[],
        nodes: HashMap::new(),
        visiting: HashSet::new(),
    };
    let mut loops = Vec::new();
    for l in loops_nodes {
        let key = ids.loop_key(&l);
        loops.push(LoopPlan { key, nodes: l });
    }
    let mut ids = Identities {
        index,
        inputs,
        loops: &loops,
        nodes: HashMap::new(),
        visiting: HashSet::new(),
    };
    let mut calls = BTreeMap::new();
    for id in listed {
        let node = index.node(id)?;
        let NodeKind::Call {
            op,
            shape,
            key_base,
            ..
        } = &node.kind
        else {
            continue;
        };
        let o = index.op(op)?;
        let resumed_source = *shape == Shape::Source && o.options.resume.is_some();
        if !(shape.is_single_call()
            || resumed_source
            || matches!(shape, Shape::RowStream | Shape::ExpandStream | Shape::Actor))
        {
            continue;
        }
        let by = o.options.by.is_some().then(|| worker_count(index, op));
        let NodeKind::Call { args, .. } = &node.kind else {
            unreachable!()
        };
        let streams: Vec<Key> = args
            .iter()
            .filter_map(|a| match &a.value {
                ArgValue::Stream { table, column, .. } => {
                    let columns = column.as_ref().map(|c| vec![c.clone()]);
                    Some(ids.table(table, columns.as_deref()))
                }
                _ => None,
            })
            .collect();
        calls.insert(
            id.clone(),
            CallPlan {
                call_key: ids.node(id),
                base: *key_base,
                ranks: ranks(index, node),
                by,
                streams,
            },
        );
    }
    let mut identities = Vec::new();
    for t in &index.spec.tables {
        if let TableSource::Node { node } = &t.source
            && listed.contains(node)
        {
            let p = index.node(node)?;
            let code = code_key(index, p);
            identities.push((t.name.clone(), String::new(), ids.node(&p.id), code));
        }
        if let TableSource::Writers { .. } = &t.source
            && !inputs.foreign.contains(&t.name)
            && let Some(key) = ids.writers_key(&t.name)
        {
            let mut code = Hasher::new("fg-writers-code");
            for p in index.producers(&t.name) {
                code.raw(&code_key(index, p).0);
            }
            identities.push((t.name.clone(), String::new(), key, code.finish()));
        }
        for c in &t.columns {
            if listed.contains(&c.node) && !c.name.starts_with('~') {
                let code = code_key(index, index.node(&c.node)?);
                identities.push((t.name.clone(), c.name.clone(), ids.node(&c.node), code));
            }
        }
    }
    Ok(StreamingPlan {
        calls,
        loops,
        identities,
    })
}

/// The op key recorded in `fg.ops`: a DDP group size is part of it (design §4).
pub(crate) fn recorded_op_key(index: &GraphIndex<'_>, op: &str, op_key: Key) -> Key {
    let group = index
        .spec
        .nodes
        .iter()
        .filter(|n| matches!(&n.kind, NodeKind::Call { op: o, .. } if o == op))
        .map(|n| ranks(index, n))
        .max()
        .unwrap_or(1);
    fg_protocol::group_op_key(op_key, group)
}
