//! The checker between a worker and the sink of its call: ports, schemas,
//! parents, row counts and emitted keys.
use super::{Binding, keys::Emitted};
use crate::{Emission, IteratorPositions, Output};
use std::sync::Arc;
use tl_core::{Map, Result, invalid};
use tl_graph::{ComputeShape, OutputDelivery, PortId};

/// A worker cannot access the raw sink. Any failed or abandoned delivery
/// permanently excludes success, even if the worker ignores the error.
pub struct CheckedOutput<'a, O> {
    pub(super) binding: Arc<Binding<'a>>,
    pub(super) scopes: u64,
    groups: crate::groups::Groups,
    pub(super) rows: Map<PortId, u64>,
    base: u64,
    // At most one parent is open. An absent leg differs from an explicit empty one.
    pub(super) parents: u64,
    /// Parents among them that the worker named as failed.
    pub(super) passed: u64,
    lengths: Map<PortId, u64>,
    keys: Emitted,
    pub(super) output: &'a mut O,
    pub(super) failed: bool,
    /// Rows that this call holds together.
    pub(super) part: u64,
    /// Leading rows kept when the call ends to be divided, and the attempts
    /// that the other rows have used.
    pub(super) divided: Option<(u64, u32)>,
    /// Rows of each port that arrived in completion order. Empty until a
    /// tagged row arrives, and then every row must be tagged.
    pub(super) seen: Map<PortId, Vec<bool>>,
    /// Gaps that the sink held before this call.
    pub(super) gaps: usize,
}

impl<'a, O: Output> CheckedOutput<'a, O> {
    pub(super) fn new(
        binding: Arc<Binding<'a>>,
        output: &'a mut O,
        base: u64,
        scopes: u64,
        groups: crate::groups::Groups,
    ) -> Self {
        Self {
            rows: binding.operation.outputs.keys().map(|port| (port.clone(), 0)).collect(),
            part: binding.part(scopes),
            gaps: output.missing().map_or(0, |gaps| gaps.len()),
            binding,
            scopes,
            groups,
            base,
            parents: 0,
            passed: 0,
            lengths: Map::new(),
            keys: Emitted::default(),
            output,
            failed: false,
            divided: None,
            seen: Map::new(),
        }
    }
}

impl<O> CheckedOutput<'_, O> {
    pub fn scopes(&self) -> u64 {
        self.scopes
    }
    pub fn rows(&self) -> &Map<PortId, u64> {
        &self.rows
    }
    /// One scalar call or one physical vector: an actor turn that can abort
    /// before mutation and restore the state that precedes it.
    pub fn single_call(&self) -> bool {
        self.scopes <= self.binding.width.map_or(1, u64::from)
    }

    fn close_parent(&self) -> Result<()> {
        let single = self.binding.call.output == OutputDelivery::Single;
        let mut lengths = self.lengths.values().copied();
        let Some(n) = lengths.next() else { return Err(invalid("missing worker output rows")) };
        let routed = self.binding.operation.routes_alternatives();
        let bad = if routed {
            single && (n != 1 || self.lengths.len() != 1)
        } else {
            self.lengths.len() != self.rows.len()
                || single && n != 1
                || self.binding.call.output != OutputDelivery::Independent && lengths.any(|m| m != n)
        };
        if bad {
            return Err(invalid("incomplete worker parent output"));
        }
        Ok(())
    }

    fn validate(&mut self, item: &mut Emission) -> Result<()>
    where
        O: Output,
    {
        if self.failed {
            return Err(invalid("worker delivery already failed"));
        }
        self.failed = true;
        let port = item.port.as_deref().unwrap_or_default();
        let fields = self.binding.fields.get(port).ok_or_else(|| invalid("unassigned worker port"))?;
        let schema = item.batch.schema_ref();
        if item.group.is_some() || !schema.metadata().is_empty() {
            return Err(invalid("unexpected worker metadata"));
        }
        if item.port.as_deref() == Some("")
            || schema.fields() != fields
            || item.batch.columns().iter().zip(fields).any(|(c, f)| !f.is_nullable() && c.null_count() > 0)
        {
            return Err(invalid("unexpected worker output schema"));
        }
        let n = item.batch.num_rows() as u64;
        if self.binding.scoped {
            let parent = item.parent.ok_or_else(|| invalid("missing worker parent"))?;
            if parent > self.parents {
                self.pass_gaps();
            }
            if parent == self.parents && parent < self.scopes {
                if !self.lengths.is_empty() {
                    self.close_parent()?;
                    self.lengths.clear();
                    self.keys.open_scope();
                }
                item.group = self.groups.identity(parent);
                self.parents += 1;
            } else if self.parents.checked_sub(1) != Some(parent) {
                return Err(invalid("invalid worker parent position"));
            }
            if self.binding.call.output == OutputDelivery::Single
                && (n != 1 || self.binding.operation.routes_alternatives() && !self.lengths.is_empty())
            {
                return Err(invalid("invalid worker parent position"));
            }
            self.groups.check(parent, &item.batch)?;
            if let Some(length) = self.lengths.get_mut(port) {
                if *length == 0 || n == 0 {
                    return Err(invalid("repeated empty worker leg"));
                }
                *length = length.checked_add(n).ok_or_else(|| invalid("worker count overflow"))?;
            } else {
                self.lengths.insert(port.to_owned(), n);
            }
            item.parent =
                Some(self.base.checked_add(parent).ok_or_else(|| invalid("worker parent overflow"))?);
        } else if let Some(parent) = item.parent {
            if !self.output.completion_order()
                || self.binding.shape != ComputeShape::Map1To1
                || n != 1
                || parent >= self.scopes
                || self.seen.is_empty() && self.rows.values().any(|&count| count != 0)
            {
                return Err(invalid("unexpected worker parent"));
            }
            let (row, rows) = (index(parent)?, index(self.scopes)?);
            let seen = self.seen.entry(port.to_owned()).or_insert_with(|| vec![false; rows]);
            if std::mem::replace(&mut seen[row], true) {
                return Err(invalid("repeated worker parent"));
            }
            item.parent =
                Some(self.base.checked_add(parent).ok_or_else(|| invalid("worker parent overflow"))?);
        } else if !self.seen.is_empty() {
            return Err(invalid("missing worker parent"));
        }
        self.keys.check(&self.binding.keys, port, &item.batch)?;
        let count = self.rows.get_mut(port).ok_or_else(|| invalid("unassigned worker port"))?;
        *count = count.checked_add(n).ok_or_else(|| invalid("worker count overflow"))?;
        if self.binding.call.output == OutputDelivery::Single && *count > self.scopes {
            return Err(invalid("too many worker output rows"));
        }
        Ok(())
    }

    /// The call succeeded: every row of every port is there. A tagged row
    /// cannot repeat, so for those the count also proves the coverage.
    pub(super) fn finish(self) -> Result<()>
    where
        O: Output,
    {
        if self.failed {
            return Err(invalid("worker ignored a delivery failure"));
        }
        if self.output.missing().is_some_and(|gaps| gaps.len() != self.gaps) {
            return Err(invalid("worker named failed rows without an error"));
        }
        if self.binding.scoped {
            if self.parents != self.scopes {
                return Err(invalid("missing worker parent coverage"));
            }
            if self.parents != 0 {
                self.close_parent()?;
            }
        } else {
            let total = if self.binding.call.output == OutputDelivery::Single {
                self.scopes
            } else {
                self.rows.values().next().copied().unwrap_or(0)
            };
            if self.binding.call.output != OutputDelivery::Independent
                && self.rows.values().any(|count| *count != total)
            {
                return Err(invalid("missing worker output rows"));
            }
        }
        Ok(())
    }
}

fn index(row: u64) -> Result<usize> {
    usize::try_from(row).map_err(|_| invalid("worker parent overflow"))
}

impl<O: Output> Output for CheckedOutput<'_, O> {
    fn consumed(&mut self) -> Option<&mut Option<IteratorPositions>> {
        self.output.consumed()
    }
    fn missing(&mut self) -> Option<&mut Vec<(u32, String)>> {
        self.output.missing()
    }
    fn completion_order(&self) -> bool {
        self.output.completion_order()
    }
    async fn emit(&mut self, mut item: Emission) -> Result<()> {
        self.validate(&mut item)?;
        self.output.emit(item).await?;
        self.failed = false;
        Ok(())
    }
    async fn burst(&mut self, open: bool) -> Result<()> {
        self.output.burst(open).await
    }
}
