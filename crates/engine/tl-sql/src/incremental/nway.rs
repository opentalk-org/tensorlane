//! Prove that a left-deep chain of INNER and LEFT equijoins, optionally
//! grouped, depends only on rows that share one partition key.
//!
//! Every input contributes one key column. Join `j` must AND an equality
//! between a column of `$in{j}` and the proven key of an earlier input; that
//! column becomes the key of `$in{j}`. By induction, every input that is not
//! null-extended in an output row carries the key of `$in0`: a matched row
//! equals a non-null key of an earlier, matched input. Only the right side of
//! a LEFT JOIN is ever null-extended, and a null key matches nothing, so the
//! rows of one key partition reproduce exactly that key's output rows,
//! including unmatched LEFT rows. Residual conjuncts still run in the full
//! plan for each partition.
use super::keys::{equality, position};
use datafusion::sql::sqlparser::ast::*;
use tl_graph::SqlSpec;

/// The key column of each input, indexed like `spec.columns`, or None when
/// the statement is not provably partitionable by the key of `$in0`.
/// `first` is the already proven key of `$in0`, the leading ORDER BY.
pub(super) fn columns(
    select: &Select,
    from: &TableWithJoins,
    by: &[Expr],
    spec: &SqlSpec,
    first: usize,
) -> Option<Vec<usize>> {
    let joins = from.joins.as_slice();
    // A single ungrouped join is the established two-input arm in keys.rs.
    if joins.is_empty()
        || (joins.len() == 1 && by.is_empty())
        || (by.is_empty() && select.having.is_some())
        || joins.len() + 1 != spec.columns.len()
    {
        return None;
    }
    // Validate every relation first: unqualified names must be unique
    // across the whole FROM clause, not just the inputs joined so far.
    let relations = std::iter::once(&from.relation)
        .chain(joins.iter().map(|j| &j.relation))
        .enumerate()
        .map(|(i, factor)| table(factor, i).then_some(factor))
        .collect::<Option<Vec<_>>>()?;
    let mut keys = vec![first];
    for (j, join) in joins.iter().enumerate() {
        use JoinOperator as J;
        let input = j + 1;
        let (J::Join(constraint) | J::Inner(constraint) | J::Left(constraint) | J::LeftOuter(constraint)) =
            &join.join_operator
        else {
            return None;
        };
        // USING over a multi-input left side does not name one key column.
        if join.global || !matches!(constraint, JoinConstraint::On(_)) {
            return None;
        }
        let (_, key) = equality(
            constraint,
            |e| match resolve(&relations, spec, e)? {
                (r, column) if r < input && keys[r] == column => Some(column),
                _ => None,
            },
            |e| match resolve(&relations, spec, e)? {
                (r, column) if r == input => Some(column),
                _ => None,
            },
        )?;
        keys.push(key);
    }
    // A group stays inside one partition only when it is keyed by the key
    // of `$in0`, which is never null-extended. A LEFT-joined key is NULL for
    // unmatched rows of every partition, so it would merge their groups.
    // Unqualified names could bind a projection alias, so require a qualifier.
    if !by.is_empty()
        && !by.iter().any(|e| {
            matches!(e, Expr::CompoundIdentifier(_)) && resolve(&relations, spec, e) == Some((0, first))
        })
    {
        return None;
    }
    Some(keys)
}

/// A plain reference to `$in{i}`. A column list alias renames every source
/// column, so its positions would not match the projected `spec.columns`.
fn table(factor: &TableFactor, i: usize) -> bool {
    let TableFactor::Table {
        name,
        alias,
        args: None,
        with_hints,
        version: None,
        with_ordinality: false,
        partitions,
        json_path: None,
        sample: None,
        index_hints,
    } = factor
    else {
        return false;
    };
    matches!(name.0.as_slice(), [ObjectNamePart::Identifier(t)] if t.value == format!("$in{i}"))
        && alias.as_ref().is_none_or(|a| a.columns.is_empty())
        && with_hints.is_empty()
        && partitions.is_empty()
        && index_hints.is_empty()
}

/// The unique (input, projected column) a column reference names. Several
/// candidates, e.g. an unqualified name present in two inputs, yield None.
fn resolve(relations: &[&TableFactor], spec: &SqlSpec, expr: &Expr) -> Option<(usize, usize)> {
    let mut found = relations.iter().enumerate().filter_map(|(i, factor)| {
        let names = spec.columns.get(i)?.iter().map(String::as_str);
        Some((i, position(factor, expr, names)?))
    });
    let first = found.next()?;
    found.next().is_none().then_some(first)
}
