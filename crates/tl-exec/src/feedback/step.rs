//! Closed feedback DAG. Each iteration starts from immutable captures plus
//! the last sealed feedback. No object locations, jobs or process control.
mod sql;
use super::stop;
use crate::{Emission, Invocation, Output, Streams, Task, WorkerCall, groups, relational, worker_fields};
use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, new_empty_array};
use arrow_schema::Schema as ArrowSchema;
use arrow_select::concat::concat_batches;
use futures_core::{Stream, stream::BoxStream};
use std::sync::Arc;
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tl_graph::{
    Delivery, Field, InputRef, InputSpec, LoopBindings, NodeId, OpKind, OpNode, PortId, Schema, SqlSpec,
};

const FRAME_LIMIT: usize = 128 << 20;

type Snapshot = Map<PortId, RecordBatch>;
#[derive(Clone)]
enum Slot {
    Rows(usize),
    Value(Field, ArrayRef),
}
type Slots = Map<InputRef, Slot>;

fn column(data: &Slots, r: &InputRef) -> Result<ArrayRef> {
    let Some(Slot::Value(_, a)) = data.get(r) else { return Err(invalid("missing loop data column")) };
    Ok(a.clone())
}
fn length(data: &Slots, r: &InputRef) -> Result<usize> {
    let Some(Slot::Rows(rows)) = data.get(r) else { return Err(invalid("missing loop row domain")) };
    Ok(*rows)
}
fn table(schema: &Schema, arrays: Vec<ArrayRef>, rows: usize) -> Result<RecordBatch> {
    // A row-domain slot and SQL COUNT(*) both need cardinality without values.
    let fields =
        if schema.is_empty() { ArrowSchema::empty() } else { ArrowSchema::new(worker_fields(schema)?) };
    RecordBatch::try_new_with_options(
        Arc::new(fields),
        arrays,
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .map_err(runtime)
}

fn projected(
    op: &OpNode,
    data: &Slots,
    domains: &sql::Domains,
    remaining: &mut usize,
) -> Result<Map<String, RecordBatch>> {
    op.inputs
        .iter()
        .map(|(slot, r)| {
            let mut batch = match data.get(r).ok_or(Error::PlanStale)? {
                Slot::Value(field, a) => {
                    let mut field = field.clone();
                    field.name = slot.clone();
                    let values = if matches!(op.input_delivery(slot), Some(Delivery::Row | Delivery::Batch)) {
                        let driver = op.inputs.get("row").ok_or(Error::PlanStale)?;
                        domains.gather(driver, r, a, length(data, driver)?, remaining)?
                    } else {
                        a.clone()
                    };
                    let rows = values.len();
                    table(&vec![field], vec![values], rows)?
                }
                Slot::Rows(n) => table(&Schema::new(), Vec::new(), *n)?,
            };
            if op.input_delivery(slot) == Some(Delivery::Latest) && batch.num_rows() > 1 {
                batch = batch.slice(batch.num_rows() - 1, 1);
            }
            Ok((slot.clone(), batch))
        })
        .collect()
}

fn join(pages: Vec<RecordBatch>, schema: &Schema) -> Result<RecordBatch> {
    if pages.len() == 1 {
        return Ok(pages.into_iter().next().unwrap());
    }
    let target = Arc::new(ArrowSchema::new(worker_fields(schema)?));
    concat_batches(&target, pages.iter()).map_err(runtime)
}

fn relations(op: &OpNode, data: &Slots) -> Result<Vec<relational::Relation>> {
    let mut fields = Map::new();
    for (slot, r) in &op.inputs {
        if let Some(Slot::Value(field, _)) = data.get(r) {
            fields.insert(slot.clone(), field.clone());
        }
    }
    relational::relations(op, &fields)
}

fn union(op: &OpNode, data: &Slots, schema: &Schema) -> Result<RecordBatch> {
    let mut pages = Vec::new();
    let target = Arc::new(ArrowSchema::new(worker_fields(schema)?));
    for source in relations(op, data)? {
        let rows = length(data, &op.inputs[&source.names[0]])?;
        let columns = source
            .names
            .iter()
            .skip(1)
            .map(|name| column(data, &op.inputs[name]))
            .collect::<Result<Vec<_>>>()?;
        let expected = source.expected()?;
        pages.push(relational::union_page(&target, &expected, &source.order, rows, |i| &columns[i])?);
    }
    join(pages, schema)
}

fn charge(left: &mut usize, batch: &RecordBatch) -> Result<()> {
    let bytes =
        batch.get_array_memory_size().saturating_add(256).saturating_add(batch.num_rows().saturating_mul(16));
    *left = left.checked_sub(bytes).ok_or_else(|| runtime("loop iteration exceeds frame capacity"))?;
    Ok(())
}

struct Collected<'a> {
    remaining: &'a mut usize,
    pages: Map<PortId, Vec<RecordBatch>>,
}
impl Output for Collected<'_> {
    async fn emit(&mut self, item: Emission) -> Result<()> {
        charge(self.remaining, &item.batch)?;
        self.pages.entry(item.port.unwrap_or_default()).or_default().push(item.batch);
        Ok(())
    }
}

pub struct Iteration<'a> {
    order: Vec<&'a OpNode>,
    domains: sql::Domains,
    slots: Slots,
    bindings: &'a LoopBindings,
    stop: Option<&'a str>,
    outputs: &'a Map<PortId, Schema>,
    feedback: Vec<&'a PortId>,
}

impl<'a> Iteration<'a> {
    pub async fn prepare(
        task: Task<'a>,
        inputs: &impl Streams,
        mut fields: Map<String, Field>,
        positions: impl Fn(&str, &str, usize) -> Result<Option<Vec<u64>>> + Send,
    ) -> Result<Self> {
        let op = task.operation;
        let OpKind::Loop { body, stop_cond, bindings, .. } = &op.kind else {
            return Err(invalid("expected loop"));
        };
        let feedback = bindings
            .feedback
            .iter()
            .map(|r| {
                bindings
                    .exports
                    .iter()
                    .find_map(|(id, out)| (out.row == *r).then_some(id))
                    .ok_or_else(|| invalid("missing sealed feedback port"))
            })
            .collect::<Result<_>>()?;
        let mut assigned: Set<&NodeId> = op.inputs.values().map(|r| &r.node).collect();
        let mut order = Vec::new();
        while order.len() < body.nodes.len() {
            let before = order.len();
            for node in body.nodes.values() {
                if assigned.contains(&node.id) || node.inputs.values().any(|r| !assigned.contains(&r.node)) {
                    continue;
                }
                if !node.actors.is_empty() {
                    return Err(invalid("actor loop requires a state barrier"));
                }
                assigned.insert(&node.id);
                order.push(node);
            }
            if before == order.len() {
                return Err(invalid("cyclic or unbound loop body"));
            }
        }
        let mut slots = Slots::new();
        for (slot, batch) in groups::read(task, inputs, op.inputs.keys()).await? {
            let r = op.inputs[&slot].clone();
            let cell = if r.column.is_some() {
                let field = fields.remove(&slot).ok_or(Error::PlanStale)?;
                let a = if batch.num_rows() == 0 {
                    new_empty_array(worker_fields(std::slice::from_ref(&field))?[0].data_type())
                } else {
                    batch.column(0).clone()
                };
                Slot::Value(field, a)
            } else {
                Slot::Rows(batch.num_rows())
            };
            slots.insert(r, cell);
        }
        let domains = sql::Domains::prepare(op, &order, positions)?;
        Ok(Self {
            order,
            domains,
            slots,
            bindings,
            stop: stop_cond.as_deref(),
            outputs: &op.outputs,
            feedback,
        })
    }

    pub async fn evaluate<W: WorkerCall, B: Stream<Item = Result<RecordBatch>> + Send>(
        &mut self,
        previous: Option<&Snapshot>,
        worker: impl Fn(&'a OpNode) -> Result<W> + Send,
        literal: impl Fn(&OpNode) -> Result<RecordBatch> + Send,
        mut view: impl FnMut(&SqlSpec, Vec<(Schema, BoxStream<'static, Result<RecordBatch>>)>) -> Result<B> + Send,
    ) -> Result<(Snapshot, Option<RecordBatch>)> {
        let mut data = self.slots.clone();
        let domains = &mut self.domains;
        let mut remaining = domains.begin();
        for &op in &self.order {
            let mut frames = Collected { remaining: &mut remaining, pages: Map::new() };
            match &op.kind {
                OpKind::Compute { .. } => {
                    Invocation::bind(op, None, projected(op, &data, domains, frames.remaining)?)?
                        .invoke(&mut worker(op)?, &mut frames)
                        .await?;
                }
                OpKind::Sql(spec) => {
                    domains.evaluate(op, spec, &data, &mut frames, &mut view).await?;
                }
                _ => {
                    let schema = op.outputs.get("").ok_or(Error::PlanStale)?;
                    let batch = match &op.kind {
                        OpKind::Input(InputSpec::Feedback(i)) => {
                            if let Some(snapshot) = previous {
                                snapshot
                                    .get(*self.feedback.get(*i).ok_or(Error::PlanStale)?)
                                    .ok_or(Error::PlanStale)?
                                    .clone()
                            } else {
                                let rows = length(&data, op.inputs.get("seed").ok_or(Error::PlanStale)?)?;
                                let values = (0..schema.len())
                                    .map(|i| {
                                        column(
                                            &data,
                                            op.inputs.get(&format!("seed.{i}")).ok_or(Error::PlanStale)?,
                                        )
                                    })
                                    .collect::<Result<_>>()?;
                                table(schema, values, rows)?
                            }
                        }
                        OpKind::Input(InputSpec::Inline(_)) => literal(op)?,
                        OpKind::Union => union(op, &data, schema)?,
                        _ => return Err(invalid("unsupported loop operation")),
                    };
                    charge(frames.remaining, &batch)?;
                    frames.pages.insert(String::new(), vec![batch]);
                }
            }
            for (port, schema) in &op.outputs {
                let batch = join(frames.pages.remove(port).unwrap_or_default(), schema)?;
                let r = InputRef {
                    node: op.id.clone(),
                    port: (!port.is_empty()).then(|| port.clone()),
                    column: None,
                };
                data.insert(r.clone(), Slot::Rows(batch.num_rows()));
                for (i, (field, array)) in schema.iter().zip(batch.columns()).enumerate() {
                    data.insert(r.at(i), Slot::Value(field.clone(), array.clone()));
                }
            }
        }
        let snapshot = self
            .bindings
            .exports
            .iter()
            .map(|(port, export)| {
                let schema = self.outputs.get(port).ok_or(Error::PlanStale)?;
                let values = export.columns.iter().map(|r| column(&data, r)).collect::<Result<_>>()?;
                Ok((port.clone(), table(schema, values, length(&data, &export.row)?)?))
            })
            .collect::<Result<_>>()?;
        let predicate = stop::evaluate(
            self.stop,
            self.bindings.stop_inputs.iter().map(|(k, r)| (k.as_str(), column(&data, r))),
        )?;
        Ok((snapshot, predicate))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Int64Array;
    use tl_graph::{LineageId, PersistMode, TypeSpec};

    #[test]
    fn nested_union_in_feedback_keeps_sparse_slot_order_and_multiplicity() -> Result<()> {
        let optional = TypeSpec::Nullable(Box::new(TypeSpec::Int));
        let schema = vec![Field::new("left", optional.clone()), Field::new("right", optional)];
        let a = InputRef::default();
        let b = InputRef { node: LineageId("b".into()), ..Default::default() };
        let inputs = Map::from([
            ("0".into(), a.clone()),
            ("0.1".into(), a.at(3)),
            ("1".into(), b.clone()),
            ("1.0".into(), b.at(2)),
            ("1.1".into(), b.at(0)),
        ]);
        let mut op = OpNode {
            id: LineageId("inner".into()),
            kind: OpKind::Union,
            inputs,
            outputs: Map::from([(String::new(), schema.clone())]),
            op_hash: "checked".into(),
            actors: vec![],
            persist: PersistMode::Stored,
            hints: Map::new(),
        };
        let value =
            |x: i64| Slot::Value(Field::new("value", TypeSpec::Int), Arc::new(Int64Array::from(vec![x])));
        let mut data = Slots::from([
            (a.clone(), Slot::Rows(1)),
            (a.at(3), value(7)),
            (b.clone(), Slot::Rows(1)),
            (b.at(2), value(11)),
            (b.at(0), value(13)),
        ]);
        let inner = union(&op, &data, &schema)?;
        let rows = InputRef { node: op.id.clone(), ..Default::default() };
        data.insert(rows.clone(), Slot::Rows(inner.num_rows()));
        for (i, field) in schema.iter().enumerate() {
            data.insert(rows.at(i), Slot::Value(field.clone(), inner.column(i).clone()));
        }
        op.id = LineageId("outer".into());
        for i in 0..2 {
            op.inputs.insert(i.to_string(), rows.clone());
            op.inputs.insert(format!("{i}.0"), rows.at(1));
            op.inputs.insert(format!("{i}.1"), rows.at(0));
        }
        let outer = union(&op, &data, &schema)?;
        assert_eq!(outer.column(0).as_ref(), &Int64Array::from(vec![7, 13, 7, 13]));
        assert_eq!(outer.column(1).as_ref(), &Int64Array::from(vec![None, Some(11), None, Some(11)]));
        Ok(())
    }
}
