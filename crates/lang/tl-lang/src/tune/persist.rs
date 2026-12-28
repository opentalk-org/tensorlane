//! Track site-level persistence provenance and validate durability constraints
//! after `tune` resolves every site's final `PersistMode`.
use super::{Compiler, DesiredGraph, InputSpec, Map, NodeId, OpKind, PersistMode, Result, Site, invalid};
use crate::{Set, physical, split};
use tl_graph::{PortRef, is_actor_slot};

#[derive(Default)]
pub struct Persistence {
    /// Controlling `Site` index for each table key (`file:name`) in `SourceMap`.
    pub table_site: Map<String, usize>,
    /// Controlling `Site` index for each derived column `(table_key, col_name)`.
    pub col_site: Map<(String, String), usize>,
    /// Loop export bindings whose ephemerality depends on both the loop site and
    /// an optional inner binding site: `(export_key, loop_site, inner_site)`.
    pub loop_exports: Vec<(String, usize, Option<usize>)>,
    /// Deferred durability checks validated after `tune()` resolves `SourceMap`.
    pub checks: Vec<DurableUse>,
}

pub enum DurableUse {
    SqlTable { site: String, table: String, name: String, columns: Vec<String> },
    SqlScalar { site: String, table: String, name: String },
    Latest { site: String, table: String, column: Option<String>, display: String },
    LatestField { site: String, table: String, field: String, display: String },
    Spread { site: String, output: String, columns: Vec<(String, String, String)> },
}

impl Persistence {
    pub fn copy_row(&mut self, from: &str, to: &str) {
        if from == to {
            return;
        }
        if let Some(&idx) = self.table_site.get(from) {
            self.table_site.insert(to.to_owned(), idx);
        }
        let exports: Vec<_> = self
            .loop_exports
            .iter()
            .filter(|(k, _, _)| k == from)
            .map(|(_, l, inner)| (to.to_owned(), *l, *inner))
            .collect();
        self.loop_exports.extend(exports);
    }

    pub fn copy_table(&mut self, from: &str, to: &str) {
        if from == to {
            return;
        }
        self.copy_row(from, to);
        let cols: Vec<_> = self
            .col_site
            .range((from.to_owned(), String::new())..)
            .take_while(|((t, _), _)| t == from)
            .map(|((_, col), &idx)| (col.clone(), idx))
            .collect();
        for (col, idx) in cols {
            self.col_site.insert((to.to_owned(), col), idx);
        }
    }

    pub fn remap_columns(&mut self, from: &str, to: &str, origins: &[(String, String)]) {
        let mapped: Vec<_> = origins
            .iter()
            .filter_map(|(out, orig)| {
                self.col_site.get(&(from.to_owned(), orig.clone())).map(|&idx| (out.clone(), idx))
            })
            .collect();
        if from == to {
            let old: Vec<_> = self
                .col_site
                .range((to.to_owned(), String::new())..)
                .take_while(|((t, _), _)| t == to)
                .map(|(k, _)| k.clone())
                .collect();
            for key in old {
                self.col_site.remove(&key);
            }
        }
        for (out, idx) in mapped {
            self.col_site.insert((to.to_owned(), out), idx);
        }
    }
}

impl Compiler<'_> {
    pub(crate) fn bind_column_site(
        &mut self,
        table: &str,
        site_idx: usize,
        persist: PersistMode,
    ) -> PersistMode {
        self.sites[site_idx].persist = persist;
        self.sites[site_idx].parent =
            (persist == PersistMode::Auto).then(|| self.persist.table_site.get(table).copied()).flatten();
        if persist == PersistMode::Auto && self.map.tables[table].ephemeral {
            PersistMode::Ephemeral
        } else {
            persist
        }
    }

    pub(crate) fn alias_site(&mut self, file: &str, name: &str, node: NodeId, persist: PersistMode) -> usize {
        let actor = self.graph.nodes.get(&node).and_then(|n| n.actors.first().cloned());
        let idx = self.sites.len();
        self.sites.push(Site {
            file: physical(file).into(),
            op: String::new(),
            edge: name.into(),
            node,
            actor,
            persist,
            parent: None,
            spread: None,
        });
        idx
    }

    /// An alias with its own tier. A column that follows the tier of its table
    /// follows the alias as well, one with a prefix of its own does not.
    pub(crate) fn alias_table(&mut self, k: &str, view: &PortRef, persist: PersistMode) {
        let (file, name) = split(k);
        let table = self.alias_site(file, name, view.row.node.clone(), persist);
        self.persist.table_site.insert(k.into(), table);
        for (column, input) in &view.columns {
            let Some(site) = self.persist.col_site.get_mut(&(k.to_owned(), column.clone())) else { continue };
            if self.sites[*site].persist != PersistMode::Auto {
                continue;
            }
            *site = self.sites.len();
            let site =
                self.alias_site(file, &format!("{name}.{column}"), input.node.clone(), PersistMode::Auto);
            self.sites[site].parent = Some(table);
        }
    }

    pub(super) fn sync_source_map(&mut self, own_mode: &[PersistMode]) {
        for (table_key, &idx) in &self.persist.table_site {
            if let Some(table) = self.map.tables.get_mut(table_key) {
                table.ephemeral = !own_mode[idx].durable();
            }
        }
        for (export_key, loop_idx, inner_idx) in &self.persist.loop_exports {
            if let Some(table) = self.map.tables.get_mut(export_key) {
                table.ephemeral =
                    !own_mode[*loop_idx].durable() || inner_idx.is_some_and(|i| !own_mode[i].durable());
            }
        }
        for ((table_key, col), &idx) in &self.persist.col_site {
            if let Some(table) = self.map.tables.get_mut(table_key) {
                if own_mode[idx].durable() {
                    table.temp.remove(col);
                } else {
                    table.temp.insert(col.clone());
                }
            }
        }
    }

    pub(super) fn validate_durability(&self) -> Result<()> {
        check_editable(&self.graph)?;
        self.check_actor_order(&self.graph)?;
        self.check_gathers(&self.graph)?;
        for check in &self.persist.checks {
            match check {
                DurableUse::SqlTable { site, table, name, columns } => {
                    let Some(t) = self.map.tables.get(table) else { continue };
                    if t.ephemeral {
                        return Err(at_site(site, invalid(format!("temp table {name} in SQL"))));
                    }
                    for col in columns {
                        if t.temp.contains(col) {
                            return Err(at_site(site, invalid(format!("temp column {col} in SQL"))));
                        }
                    }
                }
                DurableUse::SqlScalar { site, table, name } => {
                    if self.map.tables.get(table).is_some_and(|t| t.ephemeral) {
                        return Err(at_site(site, invalid(format!("temp binding {name} in SQL"))));
                    }
                }
                DurableUse::Latest { site, table, column, display } => {
                    if let Some(t) = self.map.tables.get(table)
                        && (t.ephemeral || column.as_ref().is_some_and(|c| t.temp.contains(c)))
                    {
                        return Err(at_site(
                            site,
                            invalid(format!("latest requires a committed input, {display} is temp")),
                        ));
                    }
                }
                DurableUse::LatestField { site, table, field, display } => {
                    if self.map.tables.get(table).is_some_and(|t| t.temp.contains(field)) {
                        return Err(at_site(
                            site,
                            invalid(format!("latest requires a committed input, {display}.{field} is temp")),
                        ));
                    }
                }
                DurableUse::Spread { site, output, columns } => {
                    if self.map.tables.get(output).is_some_and(|t| !t.ephemeral) {
                        for (writer, orig_col, out_col) in columns {
                            if self.map.tables.get(writer).is_some_and(|t| t.temp.contains(orig_col)) {
                                return Err(at_site(
                                    site,
                                    invalid(format!("temp column {out_col} cannot supply a durable spread")),
                                ));
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Pairing a filter with columns of the table it filters looks the kept
    /// rows up in both. That needs the stored rows, which `temp` never has.
    fn check_gathers(&self, graph: &DesiredGraph) -> Result<()> {
        for node in graph.nodes.values() {
            if let OpKind::Loop { body, .. } = &node.kind {
                self.check_gathers(body)?;
            }
            let temporary = |id: &&NodeId| graph.nodes.get(*id).is_some_and(|n| !n.persist.durable());
            if let Some(id) = rows(node).find(temporary)
                && graph.gathers_ancestor(node)
            {
                let site = |id: &NodeId| self.sites.iter().find(|s| &s.node == id);
                let name = site(id).map_or("rows", |s| s.edge.as_str());
                let error = invalid(format!("temp {name} is read together with rows of another row set"));
                return Err(match site(&node.id) {
                    Some(s) => at_site(&crate::key(&s.file, &s.edge), error),
                    None => error,
                });
            }
        }
        Ok(())
    }

    /// Temporary rows reach all of their readers while they are produced. A
    /// call that waits for an earlier call of its actor cannot be one of
    /// those readers if that earlier call needs the same rows.
    fn check_actor_order(&self, graph: &DesiredGraph) -> Result<()> {
        for node in graph.nodes.values() {
            if let OpKind::Loop { body, .. } = &node.kind {
                self.check_actor_order(body)?;
            }
            let temporary = |id: &NodeId| graph.nodes.get(id).is_some_and(|n| !n.persist.durable());
            let live = reach(graph, rows(node).filter(|id| temporary(id)), |n| {
                rows(n).filter(|id| temporary(id)).collect()
            });
            let earlier = node.inputs.iter().filter(|(slot, _)| is_actor_slot(slot)).map(|(_, r)| &r.node);
            if live.is_empty() {
                continue;
            }
            let needed = reach(graph, earlier, |n| n.inputs.values().map(|r| &r.node).collect());
            if let Some(shared) = live.intersection(&needed).next() {
                let site = |id: &NodeId| self.sites.iter().find(|s| &s.node == id);
                let name = site(shared).map_or("rows", |s| s.edge.as_str());
                let error = invalid(format!(
                    "temp {name} is not kept until this actor call can read it: an earlier call of the actor needs it first"
                ));
                return Err(match site(&node.id) {
                    Some(s) => at_site(&crate::key(&s.file, &s.edge), error),
                    None => error,
                });
            }
        }
        Ok(())
    }
}

fn rows(node: &tl_graph::OpNode) -> impl Iterator<Item = &NodeId> {
    node.inputs.iter().filter(|(slot, _)| !is_actor_slot(slot)).map(|(_, r)| &r.node)
}

fn reach<'a>(
    graph: &'a DesiredGraph,
    from: impl Iterator<Item = &'a NodeId>,
    next: impl Fn(&'a tl_graph::OpNode) -> Vec<&'a NodeId>,
) -> Set<&'a NodeId> {
    let mut seen = Set::new();
    let mut stack = from.collect::<Vec<_>>();
    while let Some(id) = stack.pop() {
        if seen.insert(id) {
            stack.extend(graph.nodes.get(id).into_iter().flat_map(&next));
        }
    }
    seen
}

fn at_site(site: &str, err: tl_core::Error) -> tl_core::Error {
    if site.is_empty() || crate::split(site).1.starts_with('$') { err } else { err.context(site) }
}

fn check_editable(graph: &DesiredGraph) -> Result<()> {
    for node in graph.nodes.values() {
        match &node.kind {
            OpKind::Input(InputSpec::Editable) if !node.persist.durable() => {
                return Err(invalid("external input cannot have persist = \"temp\""));
            }
            OpKind::Loop { body, .. } => check_editable(body)?,
            _ => {}
        }
    }
    Ok(())
}
