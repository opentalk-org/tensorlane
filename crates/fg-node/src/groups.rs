//! The state of an aggregate's groups (`aggregate`): DataFusion accumulators per group, and the
//! groups past the memory budget as rows (`Cold`), keyed by the group's row bytes in a spilling
//! `spill::Keyed`. A group leaves memory as one row: its key values, place, weight sum, last values
//! sent, and each accumulator's state (`Accumulator::state`, or MIN/MAX's extreme and its count).
//! It comes back through `merge_batch`; a recomputing accumulator comes back stale. A group back in
//! memory cancels its row (weight −1), so a group is never held twice.

use crate::spill::{Keyed, Spill, keys_of};
use crate::zset::df;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, BinaryArray, BooleanArray, Int64Array, RecordBatch, UInt32Array};
use datafusion::arrow::compute::take;
use datafusion::arrow::row::{OwnedRow, RowParser};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::Accumulator;
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use fg_model::Result;
use fg_model::ids::Key;
use lance::deps::datafusion;
use std::collections::BTreeSet;
use std::sync::Arc;

pub(crate) enum Acc {
    Retract(Box<dyn Accumulator>),
    /// MIN (`max` false) or MAX: the extreme and how many rows hold it.
    Extreme {
        max: bool,
        value: ScalarValue,
        count: i64,
        stale: bool,
    },
    Recompute {
        acc: Box<dyn Accumulator>,
        stale: bool,
    },
}

pub(crate) struct Group {
    pub(crate) key: Vec<ScalarValue>,
    pub(crate) i: i64,
    /// The sum of its rows' weights.
    pub(crate) n: i64,
    pub(crate) accs: Vec<Acc>,
    /// The values last sent; `None` before the first.
    pub(crate) last: Option<Vec<ScalarValue>>,
}

/// Groups out of memory.
pub(crate) struct Cold {
    rows: Keyed,
}

impl Cold {
    pub(crate) fn new(spill: &Spill) -> Cold {
        Cold { rows: Keyed::new(spill, "groups") }
    }

    /// Takes the groups of `rows` that are out of memory back.
    pub(crate) async fn take(
        &mut self,
        rows: &[&OwnedRow],
        parser: &RowParser,
        aggs: &[Arc<AggregateFunctionExpr>],
    ) -> Result<Vec<(OwnedRow, Group)>> {
        let bytes = BinaryArray::from_iter_values(rows.iter().map(|r| r.row().data().to_vec()));
        let keys = keys_of(&bytes)?;
        let Some(found) = self.rows.probe(&keys).await? else { return Ok(vec![]) };
        let groups = decode(&found, parser, aggs)?;
        let gone = crate::zset::weighted(&found, &vec![-1; found.num_rows()])?;
        self.rows.insert(&keys_of(found.column(0).as_ref())?, &gone).await?;
        Ok(groups)
    }

    /// Puts `groups` out of memory.
    pub(crate) async fn put(&mut self, groups: Vec<(OwnedRow, Group)>, keyed: usize) -> Result<()> {
        if groups.is_empty() {
            return Ok(());
        }
        let batch = encode(groups, keyed)?;
        self.rows.insert(&keys_of(batch.column(0).as_ref())?, &batch).await
    }

    /// Scans distinct keys currently stored in `Cold`.
    pub(crate) async fn keys(&self) -> Result<Vec<Option<Key>>> {
        let found = self.rows.scan(|b| keys_of(b.column(0).as_ref())).await?;
        Ok(found.into_iter().flatten().collect::<BTreeSet<_>>().into_iter().map(Some).collect())
    }

    /// Probes and decodes a chunk of live cold groups.
    pub(crate) async fn drain(
        &self,
        keys: &[Option<Key>],
        parser: &RowParser,
        aggs: &[Arc<AggregateFunctionExpr>],
    ) -> Result<Vec<(OwnedRow, Group)>> {
        let Some(found) = self.rows.probe(keys).await? else { return Ok(vec![]) };
        decode(&found, parser, aggs)
    }
}

fn encode(mut groups: Vec<(OwnedRow, Group)>, keyed: usize) -> Result<RecordBatch> {
    let scalars = |f: &dyn Fn(&mut Group) -> Result<Vec<ScalarValue>>, groups: &mut [(OwnedRow, Group)]| {
        let rows: Vec<Vec<ScalarValue>> = groups.iter_mut().map(|g| f(&mut g.1)).collect::<Result<_>>()?;
        (0..rows[0].len())
            .map(|j| ScalarValue::iter_to_array(rows.iter().map(|r| r[j].clone())).map_err(df))
            .collect::<Result<Vec<ArrayRef>>>()
    };
    let mut columns: Vec<(String, ArrayRef)> = vec![
        (
            "g".into(),
            Arc::new(BinaryArray::from_iter_values(groups.iter().map(|g| g.0.row().data().to_vec()))),
        ),
        ("i".into(), Arc::new(Int64Array::from_iter_values(groups.iter().map(|g| g.1.i)))),
        ("n".into(), Arc::new(Int64Array::from_iter_values(groups.iter().map(|g| g.1.n)))),
        ("sent".into(), Arc::new(BooleanArray::from_iter(groups.iter().map(|g| Some(g.1.last.is_some()))))),
    ];
    let key = scalars(&|g| Ok(g.key[..keyed].to_vec()), &mut groups)?;
    columns.extend(key.into_iter().enumerate().map(|(j, c)| (format!("k{j}"), c)));
    let naccs = groups[0].1.accs.len();
    for a in 0..naccs {
        let last = |g: &mut Group| match &g.last {
            Some(l) => Ok(vec![l[a].clone()]),
            None => Ok(vec![g.accs[a].value()?]),
        };
        columns.push((format!("l{a}"), scalars(&last, &mut groups)?.remove(0)));
        let state = |g: &mut Group| match &mut g.accs[a] {
            Acc::Retract(acc) => acc.state().map_err(df),
            Acc::Extreme { value, count, .. } => Ok(vec![value.clone(), ScalarValue::Int64(Some(*count))]),
            Acc::Recompute { .. } => Ok(vec![ScalarValue::Null]),
        };
        let state = scalars(&state, &mut groups)?;
        columns.extend(state.into_iter().enumerate().map(|(j, c)| (format!("a{a}s{j}"), c)));
    }
    Ok(RecordBatch::try_from_iter(columns)?)
}

fn decode(
    b: &RecordBatch,
    parser: &RowParser,
    aggs: &[Arc<AggregateFunctionExpr>],
) -> Result<Vec<(OwnedRow, Group)>> {
    let col = |name: &str| b.column_by_name(name).ok_or_else(|| df(format!("no group column {name}")));
    let (g, i, n, sent) =
        (col("g")?.as_binary::<i32>(), col("i")?.as_primitive::<Int64Type>(), col("n")?, col("sent")?);
    let at = |c: &ArrayRef, r: usize| ScalarValue::try_from_array(c, r).map_err(df);
    let keys: Vec<&ArrayRef> = (0..).map_while(|j| b.column_by_name(&format!("k{j}"))).collect();
    let mut out = vec![];
    for r in 0..b.num_rows() {
        let mut accs = vec![];
        for (a, agg) in aggs.iter().enumerate() {
            let state: Vec<ArrayRef> =
                (0..).map_while(|j| b.column_by_name(&format!("a{a}s{j}")).cloned()).collect();
            accs.push(match new_acc(agg)? {
                Acc::Retract(mut acc) => {
                    let one: Vec<ArrayRef> = state.iter().map(|s| s.slice(r, 1)).collect();
                    acc.merge_batch(&one).map_err(df)?;
                    Acc::Retract(acc)
                }
                Acc::Extreme { max, .. } => {
                    let ScalarValue::Int64(Some(count)) = at(&state[1], r)? else {
                        return Err(df("extreme count"));
                    };
                    Acc::Extreme { max, value: at(&state[0], r)?, count, stale: false }
                }
                acc => acc.reset(),
            });
        }
        let last = match sent.as_boolean().value(r) {
            true => Some((0..aggs.len()).map(|a| at(col(&format!("l{a}"))?, r)).collect::<Result<_>>()?),
            false => None,
        };
        let key = keys.iter().map(|k| at(k, r)).collect::<Result<_>>()?;
        let row = parser.parse(g.value(r)).owned();
        let n = n.as_primitive::<Int64Type>().value(r);
        out.push((row, Group { key, i: i.value(r), n, accs, last }));
    }
    Ok(out)
}

/// Rows `idx` of each argument column.
pub(crate) fn pick(args: &[ArrayRef], idx: &UInt32Array) -> Result<Vec<ArrayRef>> {
    Ok(args.iter().map(|a| take(a, idx, None)).collect::<std::result::Result<_, _>>()?)
}

pub(crate) fn new_acc(agg: &Arc<AggregateFunctionExpr>) -> Result<Acc> {
    let name = agg.fun().name().to_ascii_lowercase();
    if !agg.is_distinct() && (name == "min" || name == "max") {
        let value = ScalarValue::try_from(agg.field().data_type()).map_err(df)?;
        return Ok(Acc::Extreme { max: name == "max", value, count: 0, stale: false });
    }
    // An aggregate with no `retract_batch` (FIRST_VALUE, ARRAY_AGG, MEDIAN, …) has no sliding
    // accumulator, or one that cannot retract: it recomputes.
    Ok(match agg.create_sliding_accumulator() {
        Ok(sliding) if sliding.supports_retract_batch() => Acc::Retract(sliding),
        _ => Acc::Recompute { acc: agg.create_accumulator().map_err(df)?, stale: false },
    })
}

impl Acc {
    pub(crate) fn stale(&self) -> bool {
        matches!(self, Acc::Extreme { stale: true, .. } | Acc::Recompute { stale: true, .. })
    }

    /// Marked stale, so a recompute feeds it every row of its group.
    pub(crate) fn reset(mut self) -> Acc {
        match &mut self {
            Acc::Extreme { stale, .. } | Acc::Recompute { stale, .. } => *stale = true,
            Acc::Retract(_) => {}
        }
        self
    }

    pub(crate) fn fresh(&mut self) {
        if let Acc::Extreme { stale, .. } | Acc::Recompute { stale, .. } = self {
            *stale = false;
        }
    }

    pub(crate) fn apply(&mut self, plus: &[ArrayRef], minus: &[ArrayRef]) -> Result<()> {
        let n = |a: &[ArrayRef]| a.first().map_or(0, |a| a.len());
        match self {
            Acc::Retract(acc) => {
                acc.update_batch(plus).map_err(df)?;
                if n(minus) > 0 {
                    acc.retract_batch(minus).map_err(df)?;
                }
            }
            // Inserts update it; a removed row makes it stale, for `recompute` to rebuild it.
            Acc::Recompute { acc, stale } => match !*stale && n(minus) > 0 {
                true => *stale = true,
                false => acc.update_batch(plus).map_err(df)?,
            },
            Acc::Extreme { max, value, count, stale } => {
                for (arrays, sign) in [(plus, 1), (minus, -1)] {
                    let Some(a) = arrays.first() else { continue };
                    for i in 0..a.len() {
                        let v = ScalarValue::try_from_array(a, i).map_err(df)?;
                        if v.is_null() {
                            continue;
                        }
                        let order = v.partial_cmp(value).filter(|_| !value.is_null());
                        let better = order.is_none_or(|o| {
                            o == if *max { std::cmp::Ordering::Greater } else { std::cmp::Ordering::Less }
                        });
                        match (sign, better, order == Some(std::cmp::Ordering::Equal)) {
                            (1, true, false) => (*value, *count) = (v, 1),
                            (1, _, true) => *count += 1,
                            (-1, _, true) => {
                                *count -= 1;
                                *stale |= *count == 0;
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn value(&mut self) -> Result<ScalarValue> {
        match self {
            Acc::Retract(acc) | Acc::Recompute { acc, .. } => acc.evaluate().map_err(df),
            Acc::Extreme { value, .. } => Ok(value.clone()),
        }
    }
}
