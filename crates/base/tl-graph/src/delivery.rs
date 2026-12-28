//! Input domains and per-call delivery constraints.
use super::*;

impl Projection {
    /// Physical slots for one aligned value, in field order for a record.
    pub fn slots(&self) -> impl Iterator<Item = &SlotKey> {
        let (one, fields) = match self {
            Self::Slot(one) => (Some(one), None),
            Self::Record(_, fields) => (None, Some(fields.values())),
        };
        one.into_iter().chain(fields.into_iter().flatten())
    }
}

impl CallSpec {
    pub fn vectorized(&self) -> bool {
        self.args.values().any(|arg| matches!(arg, Arg::Input { delivery: Delivery::Batch, .. }))
    }

    /// Aligned columns share a domain. A cogroup supplies one domain per
    /// independent input and uses the union of their ordered key tuples.
    pub fn participants(&self) -> impl Iterator<Item = &SlotKey> {
        self.args.values().filter_map(|arg| match arg {
            Arg::Input { domain, delivery: Delivery::List | Delivery::Iterator, .. } => Some(domain),
            _ => None,
        })
    }

    /// Compiler-assigned group:0, group:1, … follow argument binding order.
    /// The argument map instead sorts kw before pos and pos:10 before pos:2.
    /// Carry an explicit order only when the first encounters disagree.
    pub fn domain_order(&self) -> Option<Vec<&SlotKey>> {
        if !matches!(self.scope, InvocationScope::Keyed { .. }) || self.participants().nth(1).is_none() {
            return None;
        }
        let mut seen = Set::new();
        let mut domains = self.participants().filter(|d| seen.insert(*d)).collect::<Vec<_>>();
        let rank = |name: &&SlotKey| name.strip_prefix("group:")?.parse::<usize>().ok();
        if domains.is_sorted_by_key(rank) {
            return None;
        }
        domains.sort_unstable_by_key(rank);
        Some(domains)
    }

    pub fn group_slot(domain: &str, position: usize) -> SlotKey {
        format!("{domain}.by:{position}")
    }

    /// The columns that each driving domain gives a call per group or window:
    /// its key columns, then those of its arguments.
    pub fn collected(&self) -> Map<&SlotKey, Vec<SlotKey>> {
        let (InvocationScope::Keyed { keys } | InvocationScope::Window { keys, .. }) = self.scope else {
            return Map::new();
        };
        let mut domains = Map::new();
        for arg in self.args.values() {
            if let Arg::Input { value, domain, delivery: Delivery::List | Delivery::Iterator } = arg {
                let slots = domains.entry(domain).or_insert_with(|| {
                    (0..keys as usize).map(|k| Self::group_slot(domain, k)).collect::<Vec<_>>()
                });
                slots.extend(value.slots().cloned());
            }
        }
        domains
    }
}

impl SqlSpec {
    /// Global, ordered and cross-input operators must close their own dependencies.
    pub fn streams_rows(&self) -> bool {
        self.incremental
            && (self.aligned != self.filtered())
            && self.columns.len() == 1
            && self.system_inputs.is_empty()
    }
}

impl Delivery {
    pub fn shared(self) -> bool {
        matches!(self, Self::Value | Self::Latest | Self::Broadcast)
    }
}

impl OpNode {
    /// Only distinct, independent logical calls can occupy separate processes.
    pub fn replicable(&self) -> bool {
        self.actors.is_empty()
            && matches!(&self.kind, OpKind::Compute { call, .. }
            if !matches!(call.scope, InvocationScope::Once | InvocationScope::Global))
    }

    /// A sampled parent must be durable before the consumer starts. The rows
    /// and the column of one sample can come from two parents.
    pub fn samples(&self, parent: &NodeId) -> bool {
        self.inputs
            .iter()
            .any(|(slot, input)| &input.node == parent && self.input_delivery(slot) == Some(Delivery::Latest))
    }

    pub fn side_slot(&self, slot: &str) -> bool {
        self.input_delivery(slot).is_some_and(Delivery::shared)
    }

    /// One complete scope and one aligned output row.
    pub fn scalar_once(&self) -> bool {
        self.actors.is_empty()
            && self.outputs.len() == 1
            && self.outputs.contains_key("")
            && matches!(&self.kind, OpKind::Compute { call, shape: ComputeShape::Once, .. }
                if call.scope == InvocationScope::Once && call.output == OutputDelivery::Single)
    }

    /// A single invocation whose only output row is its scope: a scalar
    /// `once` call or a global (`group all`/`cogroup all`) reduction. A
    /// predicate refresh selects the whole invocation or nothing.
    pub fn one_row_scope(&self) -> bool {
        self.scalar_once()
            || self.actors.is_empty()
                && self.outputs.len() == 1
                && self.outputs.contains_key("")
                && matches!(&self.kind, OpKind::Compute { call, shape: ComputeShape::Reduce, .. }
                    if call.scope == InvocationScope::Global && call.output == OutputDelivery::Single)
    }

    /// Whether a group or window whose input rows did not change can keep its
    /// earlier result. Alternatives do not record their order across tables,
    /// and a blob belongs to the call that wrote it.
    pub fn keeps_scopes(&self) -> bool {
        let OpKind::Compute { call, shape: ComputeShape::Reduce | ComputeShape::ManyToMany, .. } = &self.kind
        else {
            return false;
        };
        call.order == InputOrder::Input
            && !call.collected().is_empty()
            && self.persist.durable()
            && self.actors.is_empty()
            && self.secret_names().is_empty()
            && !self.routes_alternatives()
            && self.value_slots().all(|slot| self.input_delivery(slot) != Some(Delivery::Latest))
            && self.outputs.values().flatten().all(|field| !field.ty.contains_blob())
    }

    /// One Python state transition per logical scope, regardless of output count.
    /// A physical vector (`@batch<=N`) applies its rows in input order and
    /// journals the state only at the vector boundary.
    pub fn scalar_actor(&self) -> bool {
        let OpKind::Compute { shape, runtime: Runtime::Python, call } = &self.kind else { return false };
        self.actors.len() == 1
            && !self.actors[0].is_empty()
            && !self.outputs.is_empty()
            && self.outputs.contains_key("") == (self.outputs.len() == 1)
            && match shape {
                ComputeShape::Once | ComputeShape::Source => {
                    call.scope == InvocationScope::Once
                        && (*shape == ComputeShape::Once) == (call.output == OutputDelivery::Single)
                }
                ComputeShape::Reduce | ComputeShape::ManyToMany => {
                    !matches!(call.scope, InvocationScope::Once | InvocationScope::Row)
                        && (*shape == ComputeShape::Reduce) == (call.output == OutputDelivery::Single)
                }
                _ => self.stream_driver() == Some("row"),
            }
    }

    pub fn uses_actor_secret(&self, name: &str) -> bool {
        match &self.kind {
            OpKind::Loop { body, .. } => body.nodes.values().any(|op| op.uses_actor_secret(name)),
            _ => !self.actors.is_empty() && self.secret_names().contains(name),
        }
    }

    pub fn actor_input(&self, slot: &str) -> Option<&ActorId> {
        match &self.kind {
            OpKind::Loop { body, .. } => {
                body.actors.get_key_value(slot.strip_prefix("$actor:")?).map(|(id, _)| id)
            }
            _ if slot == ACTOR_STATE => self.actors.first(),
            _ => None,
        }
    }

    pub fn actor_parent(&self) -> Option<&NodeId> {
        self.inputs.get(ACTOR_STATE).map(|input| &input.node)
    }

    pub fn value_slots(&self) -> impl Iterator<Item = &SlotKey> {
        self.inputs.keys().filter(|slot| !is_actor_slot(slot))
    }

    /// Named alternatives filter rows by record type. Numeric ports of a
    /// positional tuple preserve alignment unless delivery is Independent.
    pub fn routes_alternatives(&self) -> bool {
        matches!(self.kind, OpKind::Compute { .. })
            && self.outputs.len() > 1
            && !self.outputs.contains_key("0")
    }

    /// A live row operation needs the domain stream alongside its projected
    /// columns. A grouped operation instead derives its own scope boundaries.
    pub fn stream_driver(&self) -> Option<&'static str> {
        match &self.kind {
            OpKind::Sql(spec) if spec.streams_rows() => Some("$in0"),
            OpKind::Compute { call, shape, .. }
                if call.scope == InvocationScope::Row
                    && match shape {
                        ComputeShape::Map1To1 => call.output == OutputDelivery::Single,
                        ComputeShape::Expand1ToN => {
                            matches!(
                                call.output,
                                OutputDelivery::List | OutputDelivery::Iterator | OutputDelivery::Independent
                            )
                        }
                        _ => false,
                    } =>
            {
                Some("row")
            }
            _ => None,
        }
    }

    /// Completion order can be streamed when membership follows directly
    /// from a parent ordinal. Keyed scopes still need their canonical keys.
    pub fn ready_scope(&self) -> Option<InvocationScope> {
        let OpKind::Compute { call, .. } = &self.kind else { return None };
        (call.order == InputOrder::Ready
            && matches!(
                call.scope,
                InvocationScope::Global
                    | InvocationScope::Window { keys: 0, count: 1.. }
                    | InvocationScope::Ranks { count: 1.., .. }
            ))
        .then_some(call.scope)
    }

    pub fn concurrent_map(&self) -> bool {
        self.actors.is_empty()
            && self.outputs.len() == 1
            && matches!(
                &self.kind,
                OpKind::Compute { shape: ComputeShape::Map1To1, runtime: Runtime::Python, .. }
            )
            && self.hints.get("concurrency").and_then(|hint| hint.parse::<u32>().ok()).is_some_and(|n| n > 1)
    }

    /// An independent iterator can advance on the first frame. A window
    /// closes on the last required member of its key.
    pub fn pulls_from(&self, parents: &[NodeId]) -> bool {
        // One publisher supplies each domain. Concurrent maps can also seal a completion trace.
        if parents.is_empty() {
            return false;
        }
        // Every slot of a producer uses the same route. A closed side or
        // driver retains its scoped stored grant beside the live parents.
        let sides = self.has_side_inputs();
        let mixed = sides || matches!(self.kind, OpKind::Union | OpKind::Compute { .. });
        let mut live = Set::new();
        let mut drivers = Set::new();
        for (slot, input) in &self.inputs {
            if crate::is_actor_slot(slot) {
                // State moves only once the previous call is complete.
                if parents.binary_search(&input.node).is_ok() {
                    return false;
                }
                continue;
            }
            if !mixed || parents.binary_search(&input.node).is_ok() {
                live.insert(&input.node);
            }
            if !sides || !self.side_slot(slot) {
                drivers.insert(&input.node);
            }
        }
        if live.into_iter().ne(parents) {
            return false;
        }
        if matches!(self.kind, OpKind::Union) {
            return true;
        }
        if let Some(slot) = self.stream_driver() {
            // A row map can read aligned extension columns from distinct
            // writers. Its single domain slot still owns order and identity.
            return (slot == "row" || drivers.len() == 1)
                && self.inputs.get(slot).is_some_and(|r| r.column.is_none());
        }
        let OpKind::Compute { call, .. } = &self.kind else {
            return false;
        };
        // A window or rank can read several columns from one driving domain.
        let one = || {
            let mut domains = call.participants();
            domains
                .next()
                .is_some_and(|first| self.inputs.contains_key(first) && domains.all(|domain| domain == first))
        };
        match call.scope {
            InvocationScope::Once => sides && drivers.is_empty(),
            InvocationScope::Global | InvocationScope::Keyed { keys: 1.. } => {
                call.participants().next().is_some()
                    && call.participants().all(|domain| self.inputs.contains_key(domain))
                    && call.args.values().all(|arg| match arg {
                        Arg::Input { delivery, .. } => {
                            matches!(delivery, Delivery::Iterator | Delivery::List) || delivery.shared()
                        }
                        _ => true,
                    })
            }
            InvocationScope::Window { count, .. } | InvocationScope::Ranks { count, .. } => {
                count > 0 && one()
            }
            _ => false,
        }
    }

    /// One row in and one row out at batch size one, with only fixed side
    /// and constructor inputs. Operation policy must separately authorize any
    /// retention or reuse decision.
    pub fn scalar_map(&self) -> bool {
        self.eligible_row_map(false)
    }

    /// One logical row in with fixed side and constructor inputs, allowing
    /// physical `@batch<=N` delivery for value deduplication. Besides a plain
    /// row map, an input-ordered row expansion or routed alternative is
    /// eligible: its value is the bundle of one parent's emissions.
    pub fn value_dedup_eligible(&self) -> bool {
        let scoped = matches!(&self.kind, OpKind::Compute { shape, call, .. }
            if call.order == InputOrder::Input
                && (*shape == ComputeShape::Expand1ToN || self.routes_alternatives()))
            && self.stream_driver() == Some("row")
            && self.inputs.get("row").is_some_and(|row| row.column.is_none());
        self.eligible_row_map(true) || (scoped || self.splits_rows()) && self.eligible_arguments(true)
    }

    fn eligible_row_map(&self, allow_batch: bool) -> bool {
        self.projection_slot() == Some("row") && self.eligible_arguments(allow_batch)
    }

    /// No actor and no secret: constructor values are fixed and arguments are
    /// delivered per row, as constants or (`allow_batch`) as vectors.
    fn eligible_arguments(&self, allow_batch: bool) -> bool {
        fn eligible(arg: &Arg, allow_batch: bool) -> bool {
            match arg {
                Arg::Literal(_) | Arg::Tensor(..) => true,
                Arg::Input { delivery, .. } => {
                    matches!(delivery, Delivery::Row | Delivery::Value | Delivery::Broadcast)
                        || (allow_batch && *delivery == Delivery::Batch)
                }
                Arg::List(items) | Arg::Tuple(items) => items.iter().all(|a| eligible(a, allow_batch)),
                Arg::Record(_, fields) => fields.values().all(|a| eligible(a, allow_batch)),
                Arg::Secret(_) => false,
            }
        }
        let OpKind::Compute { call, .. } = &self.kind else { return false };
        self.actors.is_empty()
            && call.constructor.values().all(|a| eligible(a, false))
            && call.args.values().all(|a| eligible(a, allow_batch))
    }

    pub fn has_side_inputs(&self) -> bool {
        self.inputs.keys().any(|slot| slot.starts_with("side:"))
    }

    /// Domain and key slots drive the call. A side input and its projections
    /// are dependencies outside the driving domain.
    pub fn input_delivery(&self, slot: &str) -> Option<Delivery> {
        let OpKind::Compute { call, .. } = &self.kind else { return None };
        let mut path = slot.strip_prefix("side:").unwrap_or(slot).split('.');
        let mut arg = call.args.get(path.next()?)?;
        loop {
            arg = match arg {
                Arg::Input { delivery, .. } => return Some(*delivery),
                Arg::Record(_, fields) => fields.get(path.next()?)?,
                Arg::List(items) | Arg::Tuple(items) => items.get(path.next()?.parse::<usize>().ok()?)?,
                _ => return None,
            };
        }
    }
}
