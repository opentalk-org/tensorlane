//! Which statements can run as independent ranges of one table.
use super::{PreparedQuery, ScanTable};
use crate::{
    CatalogView, InputSchema,
    incremental::{Local, equality, position},
};
use datafusion::sql::sqlparser::ast::{
    self, Expr, GroupByExpr, JoinConstraint as Constraint, JoinOperator as Join, SetExpr, Statement,
    TableFactor, Visit,
};
use tl_core::{Hash, Map};
use tl_graph::TypeSpec::{self, Int, Named};

/// How to cut the first table of a statement into independent ranges.
#[derive(Debug, PartialEq, Eq)]
pub struct ScanPartition {
    pub table: ScanTable,
    /// The root whose rows are cut.
    pub root: Hash,
    /// The column of each root that must hold whole keys within a range.
    /// Empty when the ranges can cut between any two rows.
    pub keys: Map<Hash, usize>,
}

impl PreparedQuery {
    /// Disjoint input ranges can run independently only when concatenating
    /// their outputs is equivalent to evaluating the complete statement.
    pub fn partition_root(&self, views: &[CatalogView]) -> Option<ScanPartition> {
        let Statement::Query(q) = &self.statement else { return None };
        let SetExpr::Select(s) = &*q.body else { return None };
        let [from] = s.from.as_slice() else { return None };
        // Groups stay complete when each worker holds every row of its keys.
        let grouped = match &s.group_by {
            GroupByExpr::Expressions(by, _) if by.is_empty() => None,
            GroupByExpr::Expressions(by, options) if options.is_empty() && from.joins.is_empty() => Some(by),
            _ => return None,
        };
        let safe = q.with.is_none()
            && q.order_by.is_none()
            && q.limit_clause.is_none()
            && q.fetch.is_none()
            && s.top.is_none()
            && s.distinct.is_none()
            && (grouped.is_some() || s.having.is_none())
            && s.qualify.is_none()
            && s.named_window.is_empty()
            && s.connect_by.is_empty()
            && s.sort_by.is_empty()
            && s.cluster_by.is_empty()
            && s.distribute_by.is_empty()
            && s.lateral_views.is_empty()
            && s.visit(&mut if grouped.is_some() { Local::Aggregate } else { Local::Scalar }).is_continue();
        if !safe || self.inputs.len() != 1 + from.joins.len() {
            return None;
        }
        let bound = |factor: &TableFactor| {
            let TableFactor::Table { name, args: None, sample: None, with_ordinality: false, .. } = factor
            else {
                return None;
            };
            let table = ScanTable::named(name)?;
            let (root, schema) = table.bound(views)?;
            Some((table, root, schema))
        };
        let direct = |factor: &TableFactor| bound(factor).filter(|(_, _, schema)| schema.aligned.is_none());
        // An extended table splits its sources in lockstep; joins keep a single root per side.
        let (table, root, left_schema) =
            if from.joins.is_empty() { bound(&from.relation)? } else { direct(&from.relation)? };
        let mut keys = Map::new();
        if let Some(by) = grouped {
            // Only a non-null Int key has the block bounds used to cut ranges.
            let names = || left_schema.fields.iter().map(|f| f.name.as_str());
            let key = by.iter().find_map(|e| {
                let i = position(&from.relation, e, names())?;
                (left_schema.fields.get(i)?.ty == TypeSpec::Int).then_some(i)
            })?;
            let (key_root, key) = match &left_schema.aligned {
                Some(layout) => layout.physical(key).map(|(r, i)| (r.clone(), i))?,
                None => (root.clone(), key),
            };
            return Some(ScanPartition { table, root: root.clone(), keys: Map::from([(key_root, key)]) });
        }
        if !from.joins.is_empty() {
            let [join] = from.joins.as_slice() else { return None };
            let (Join::Inner(on) | Join::Join(on) | Join::Left(on) | Join::LeftOuter(on)) =
                &join.join_operator
            else {
                return None;
            };
            // Any decoded column crosses the shuffle as Arrow IPC. Blob
            // descriptors stay with the reader that can resolve them. The caller
            // broadcasts only inputs with a provable decoded footprint, and
            // workers enforce the exchange budget for variable-width data.
            let (_, right, schema) = direct(&join.relation)?;
            let transferable = |schema: &InputSchema| {
                schema.fields.iter().all(|f| !f.ty.contains_blob() && !matches!(f.ty, Named(_)))
            };
            if root == right || !transferable(schema) {
                return None;
            }
            // A mandatory unmodified equality lets workers hash both
            // sides even when the join has additional residual predicates.
            let key = |factor: &TableFactor, fields: &InputSchema, expr: &Expr| {
                let names = fields.fields.iter().map(|f| f.name.as_str());
                let index = position(factor, expr, names)?;
                (fields.fields.get(index)?.ty == Int).then_some(index)
            };
            if transferable(left_schema)
                && let Some((l, r)) =
                    equality(on, |e| key(&from.relation, left_schema, e), |e| key(&join.relation, schema, e))
            {
                keys.insert(root.clone(), l);
                keys.insert(right.clone(), r);
            } else if !matches!(
                on,
                Constraint::On(Expr::BinaryOp { op: ast::BinaryOperator::Eq, .. }) | Constraint::Using(_)
            ) {
                return None;
            }
        }
        Some(ScanPartition { table, root: root.clone(), keys })
    }
}
