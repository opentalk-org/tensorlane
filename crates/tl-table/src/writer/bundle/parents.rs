//! A parent closes only after every declared leg has been observed.
//! An empty leg still contributes an explicit end offset.
use crate::writer::bundle::{
    Buffer, Bundle, Children, Driver, Layout, Leg, Map, Offsets, OutputDelivery, Parent, Parents, Splice,
    Tags, WriteUnit,
};
use tl_core::{Error, Result, invalid};
use tl_owner::Owner;
use tl_pack::MIB;
use tl_storage::ObjectStore;

impl Parents {
    pub(super) fn available(&self) -> usize {
        (128 * MIB).saturating_sub(self.legs.values().map(|leg| leg.buffer.bytes).sum())
    }

    pub(super) fn open<S>(unit: &WriteUnit, store: &Owner<S>, spec: &Bundle) -> Result<Self> {
        let mut legs = Map::new();
        let node = &unit.output.output.node;
        for (tag, (port, schema)) in spec.outputs.iter().enumerate() {
            let namespace = spec.namespace(node, port);
            let buffer = Buffer::open(unit, store, &namespace, schema, port)?;
            legs.insert(
                port.clone(),
                Leg {
                    buffer,
                    tag,
                    count: None,
                    offsets: Offsets::default(),
                    emitted: 0,
                    selected: matches!(&unit.layout, Layout::Expansion { driver: Parent::Selected(..), .. })
                        .then(Offsets::default),
                    keys: Map::new(),
                    order: (matches!(unit.layout, Layout::Expansion { driver: Parent::Stream(_), .. })
                        && !spec.keys[port].is_empty())
                    .then(crate::writer::keys::Keys::default),
                    prior: tl_owner::Tree::default(),
                    children: (!matches!(
                        unit.layout,
                        Layout::Aligned(_)
                            | Layout::Patch(_)
                            | Layout::Transient(Some(_))
                            | Layout::Live { .. }
                            | Layout::Expansion { driver: Parent::Stream(_), .. }
                    ))
                    .then(|| Children::new(&namespace)),
                },
            );
        }
        Ok(Self {
            metadata_only: false,
            legs,
            tags: spec.routes.then(|| Tags::new(spec.outputs.len())),
            parent: None,
            dense: false,
            driver: if let Layout::Expansion { driver: Parent::Closed(root), .. } = &unit.layout {
                Some(Driver::open(store, root)?)
            } else {
                None
            },
            scope: Vec::new(),
            ordinal: 0,
        })
    }

    fn close<S>(&mut self, store: &Owner<S>, spec: &Bundle) -> Result<()> {
        let mut aligned = None;
        let mut sum = 0u64;
        let mut flush = false;
        for leg in self.legs.values_mut() {
            let n = leg.count.take().ok_or_else(|| invalid("missing output leg for parent"))?;
            if spec.aligned() && *aligned.get_or_insert(n) != n {
                return Err(invalid("unequal tuple leg lengths for parent"));
            }
            sum = sum.checked_add(n).ok_or(Error::PlanStale)?;
            leg.emitted = leg.emitted.checked_add(n).ok_or(Error::PlanStale)?;
            if let Some(selected) = &mut leg.selected {
                selected.end(leg.emitted);
                if selected.full() {
                    store.write(|tx, _| selected.flush(tx))?;
                }
            }
            leg.offsets.end(leg.buffer.total);
            flush |= leg.offsets.full();
            if !leg.prior.0.is_empty() && !leg.keys.is_empty() {
                store.read(|tx, _| {
                    let keys = leg.keys.keys().cloned().collect::<Vec<_>>();
                    if leg.prior.get_many(tx, &keys)?.iter().any(Option::is_some) {
                        return Err(invalid("duplicate output key in parent"));
                    }
                    Ok(())
                })?;
            }
            leg.prior = tl_owner::Tree::default();
            leg.keys.clear();
        }
        if spec.delivery == OutputDelivery::Single
            && (if spec.routes { sum } else { aligned.unwrap_or(0) }) != 1
        {
            return Err(invalid("expected one result per parent"));
        }
        if flush {
            store.write(|tx, _| self.legs.values_mut().try_for_each(|leg| leg.offsets.flush(tx)))?;
        }
        Ok(())
    }

    pub(super) async fn advance<S: ObjectStore>(
        &mut self,
        splice: &mut Option<Splice<'_>>,
        store: &Owner<S>,
        spec: &Bundle,
        unit: &WriteUnit,
        parent: Option<u64>,
        group: Option<String>,
    ) -> Result<()> {
        if group.is_some() && (!spec.keyed || parent == self.parent) {
            return Err(invalid("unexpected group key"));
        }
        let Some(next) = parent else {
            if self.parent.is_some()
                || !matches!(
                    unit.layout,
                    Layout::Aligned(_) | Layout::Patch(_) | Layout::Transient(Some(_)) | Layout::Live { .. }
                )
                || spec.delivery != OutputDelivery::Single
                || spec.routes
            {
                return Err(invalid("missing output parent"));
            }
            self.dense = true;
            return Ok(());
        };
        if self.dense {
            return Err(invalid("mixed dense and parent output"));
        }
        if self.parent == Some(next) {
            return Ok(());
        }
        if self.parent.map_or(next != 0, |p| p.checked_add(1) != Some(next)) {
            return Err(invalid("out of order or missing parent"));
        }
        if self.parent.is_some() {
            self.close(store, spec)?;
        }
        self.ordinal = 0;
        self.scope.clear();
        if let Some(splice) = splice {
            let scope = splice.advance(store, unit, self).await?.ok_or(Error::PlanStale)?;
            self.scope.extend(scope);
        } else if let Some(driver) = &mut self.driver {
            self.scope.extend(driver.next(store)?);
        } else if spec.keyed {
            let hash = group
                .filter(|hash| hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()))
                .ok_or_else(|| invalid("missing group identity"))?;
            self.scope.extend(hash.as_bytes());
        } else {
            self.scope.extend(next.to_le_bytes());
        }
        self.parent = Some(next);
        Ok(())
    }

    pub(super) fn finish<S>(
        &mut self,
        store: &Owner<S>,
        spec: &Bundle,
        unit: &WriteUnit,
        scopes: u64,
    ) -> Result<()> {
        if let Layout::Aligned(root)
        | Layout::Transient(Some(root))
        | Layout::Expansion { driver: Parent::Closed(root), .. } = &unit.layout
            && scopes != root.rows
        {
            return Err(invalid("scope count differs from assigned input"));
        }
        if matches!(&unit.layout,Layout::Patch(patch) if patch.change.rows!=scopes) {
            return Err(Error::PlanStale);
        }
        if self.dense {
            if self.legs.values().any(|leg| leg.buffer.total != scopes) {
                return Err(invalid("incomplete dense tuple"));
            }
        } else {
            if self.parent.map_or(Some(0), |p| p.checked_add(1)) != Some(scopes) {
                return Err(invalid("incomplete parent coverage"));
            }
            if self.parent.is_some() {
                self.close(store, spec)?;
            }
        }
        Ok(())
    }
}
