//! DataFusion sees only a callback bound to one immutable input. Planning a
//! scan, including for EXPLAIN, never invokes application code.
//! Stored scans receive Int64 range filters as block-pruning evidence. They
//! are reported Inexact, so DataFusion still evaluates them on every row.
use super::{Aligned, provenance::Virtuals, replay};
use crate::{InputSchema, Prune, Scan, schema::types};
use arrow_array::RecordBatch;
use async_trait::async_trait;
use datafusion::{
    arrow::datatypes::{DataType, Schema as ArrowSchema, SchemaRef},
    catalog::{Session, TableProvider},
    common::{DataFusionError, Result as DfResult, ScalarValue},
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{
        Between, BinaryExpr, Expr, Operator, TableProviderFilterPushDown, TableType, expr::InList,
    },
    physical_plan::{
        ExecutionPlan,
        stream::RecordBatchStreamAdapter,
        streaming::{PartitionStream, StreamingTableExec},
    },
};
use futures::{
    StreamExt,
    stream::{self, BoxStream},
};
use std::{
    fmt,
    sync::{Arc, Mutex},
};
use tl_core::{Hash, Result, Set, invalid, runtime};
use tl_graph::{Schema, TypeSpec};

pub(crate) type Input = BoxStream<'static, Result<RecordBatch>>;
pub(crate) type Reader = Arc<dyn Fn(Scan<'_>) -> Input + Send + Sync>;
/// A reader that may skip blocks proven not to satisfy the pruning evidence.
pub(crate) type Pruned = Arc<dyn Fn(Scan<'_>, Option<&Prune>) -> Input + Send + Sync>;

enum Source {
    Stored { root: Hash, fields: Schema, read: Pruned },
    Aligned { layout: Arc<Aligned>, read: Reader },
    Pipeline { input: Mutex<replay::Pipeline>, virtuals: Option<Virtuals> },
}

pub(crate) struct Table {
    pub(crate) native: SchemaRef,
    schema: SchemaRef,
    source: Arc<Source>,
}

impl Table {
    pub fn stored(root: &Hash, fields: &InputSchema, read: Pruned, widen: &Set<usize>) -> Result<Self> {
        if root.is_empty() {
            return Err(invalid("missing SQL input root"));
        }
        let native = types::bound(fields)?;
        Ok(Self {
            schema: crate::blobs::bind(fields, &native, widen)?,
            native,
            source: Arc::new(match &fields.aligned {
                Some(layout) if layout.root() == root => {
                    // Aligned sources combine several roots; they are never pruned.
                    let read: Reader = Arc::new(move |scan| read(scan, None));
                    Source::Aligned { layout: layout.clone(), read }
                }
                Some(_) => return Err(invalid("wrong SQL row root")),
                None => Source::Stored { root: root.clone(), fields: fields.fields.clone(), read },
            }),
        })
    }
    /// `virtuals` were declared on `fields`; `stream` does not hold them.
    pub fn pipeline(
        fields: InputSchema,
        virtuals: Option<Virtuals>,
        stream: Input,
        widen: &Set<usize>,
    ) -> Result<Self> {
        let native = types::bound(&fields)?;
        let schema = crate::blobs::bind(&fields, &native, widen)?;
        types::require_layout(&schema)?;
        Ok(Self {
            schema,
            native,
            source: Arc::new(Source::Pipeline { input: Mutex::new(replay::Pipeline::new(stream)), virtuals }),
        })
    }
}

impl fmt::Debug for Table {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("BoundTable")
    }
}

#[async_trait]
impl TableProvider for Table {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|filter| match self.prune(filter) {
                Some(_) => TableProviderFilterPushDown::Inexact,
                None => TableProviderFilterPushDown::Unsupported,
            })
            .collect())
    }
    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let columns = projection.cloned().unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let schema = Arc::new(self.schema.project(&columns)?);
        if let Source::Pipeline { input, virtuals } = &*self.source {
            input
                .lock()
                .map_err(|_| DataFusionError::Execution("SQL pipeline state poisoned".into()))?
                .register(&sources(virtuals.as_ref(), &columns));
        } else {
            types::require_layout(&schema).map_err(external)?;
        }
        let mut terms: Vec<Prune> = filters.iter().filter_map(|f| self.prune(f)).collect();
        let prune = if terms.len() > 1 { Some(Prune::All(terms)) } else { terms.pop() };
        let partition = Partition { schema: schema.clone(), source: self.source.clone(), columns, prune };
        Ok(Arc::new(StreamingTableExec::try_new(schema, vec![Arc::new(partition)], None, [], false, limit)?))
    }
}

impl Table {
    /// Only stored single-root tables carry per-block Int64 extrema.
    fn prune(&self, filter: &Expr) -> Option<Prune> {
        let Source::Stored { fields, .. } = &*self.source else { return None };
        prune(filter, &self.schema, fields)
    }
}

/// Translate a positive Int64 range predicate on bare stored columns. Any
/// other shape, including casts, NOT, NOT IN and IS [NOT] NULL, is refused.
/// NULL never satisfies a comparison, so NULL rows and NULL operands that
/// cannot qualify a row may be ignored, matching DataFusion's filter semantics.
fn prune(expr: &Expr, schema: &ArrowSchema, fields: &Schema) -> Option<Prune> {
    let column = |e: &Expr| {
        let Expr::Column(c) = e else { return None };
        let i = schema.index_of(&c.name).ok()?;
        let ty = match &fields.get(i)?.ty {
            TypeSpec::Nullable(ty) => ty.as_ref(),
            ty => ty,
        };
        (*ty == TypeSpec::Int && schema.field(i).data_type() == &DataType::Int64).then_some(i)
    };
    let int = |e: &Expr| match e {
        Expr::Literal(ScalarValue::Int64(Some(v)), _) => Some(*v),
        _ => None,
    };
    // A NULL operand, possibly cast by coercion, can never make a row qualify.
    fn null(e: &Expr) -> bool {
        match e {
            Expr::Literal(v, _) => v.is_null(),
            Expr::Cast(c) => null(&c.expr),
            Expr::TryCast(c) => null(&c.expr),
            _ => false,
        }
    }
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::And, right }) => {
            match (prune(left, schema, fields), prune(right, schema, fields)) {
                (Some(l), Some(r)) => Some(Prune::All(vec![l, r])),
                (one, other) => one.or(other),
            }
        }
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Or, right }) => {
            // `p OR NULL` and `p OR column = NULL` qualify exactly the rows of `p`.
            let side = |e: &Expr| match e {
                e if null(e) => Some(None),
                Expr::BinaryExpr(BinaryExpr { left, op, right })
                    if matches!(
                        op,
                        Operator::Eq
                            | Operator::NotEq
                            | Operator::Lt
                            | Operator::LtEq
                            | Operator::Gt
                            | Operator::GtEq
                    ) && (null(left) || null(right)) =>
                {
                    Some(None)
                }
                other => prune(other, schema, fields).map(Some),
            };
            match (side(left)?, side(right)?) {
                (Some(l), Some(r)) => Some(Prune::Any(vec![l, r])),
                (one, other) => one.or(other),
            }
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            let (i, v, op) = match (column(left), int(right)) {
                (Some(i), Some(v)) => (i, v, *op),
                _ => (column(right)?, int(left)?, op.swap()?),
            };
            let (lo, hi) = match op {
                Operator::Eq => (v, v),
                Operator::Lt => (i64::MIN, v.checked_sub(1)?),
                Operator::LtEq => (i64::MIN, v),
                Operator::Gt => (v.checked_add(1)?, i64::MAX),
                Operator::GtEq => (v, i64::MAX),
                _ => return None,
            };
            Some(Prune::Range(i, lo, hi))
        }
        Expr::Between(Between { expr, negated: false, low, high }) => {
            Some(Prune::Range(column(expr)?, int(low)?, int(high)?))
        }
        Expr::InList(InList { expr, list, negated: false }) => {
            let i = column(expr)?;
            let mut values = Vec::with_capacity(list.len());
            for item in list {
                // A NULL element can only make IN unknown, never true.
                if !null(item) {
                    values.push(Prune::Range(i, int(item)?, int(item)?));
                }
            }
            (!values.is_empty()).then_some(Prune::Any(values))
        }
        _ => None,
    }
}

/// The columns of a pipeline's stream that a scan reads.
fn sources(virtuals: Option<&Virtuals>, columns: &[usize]) -> Vec<usize> {
    let source = |&column: &usize| virtuals.map_or(column, |v| v.source(column));
    columns.iter().map(source).collect()
}

struct Partition {
    schema: SchemaRef,
    source: Arc<Source>,
    columns: Vec<usize>,
    prune: Option<Prune>,
}
impl fmt::Debug for Partition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("BoundScan").field(&self.columns).finish()
    }
}

impl Partition {
    /// A pipeline's readers share a stream of the union of their columns.
    fn project(&self, (input, union): (Input, Vec<usize>)) -> Result<Input> {
        let Source::Pipeline { virtuals, .. } = &*self.source else { return Ok(input) };
        let inputs = sources(virtuals.as_ref(), &self.columns)
            .iter()
            .map(|column| union.binary_search(column))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| invalid("SQL scan column was not registered"))?;
        let (source, columns) = (self.source.clone(), self.columns.clone());
        let page = move |page: RecordBatch| match &*source {
            Source::Pipeline { virtuals: Some(virtuals), .. } => virtuals.page(&page, &columns, &inputs),
            _ if inputs.iter().copied().eq(0..page.num_columns()) => Ok(page),
            _ => page.project(&inputs).map_err(runtime),
        };
        Ok(input.map(move |item| item.and_then(&page)).boxed())
    }
}

impl PartitionStream for Partition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let schema = self.schema.clone();
        let columns = &self.columns;
        let stream = match &*self.source {
            Source::Stored { fields, root, read } => {
                // Empty projections preserve cardinality without downloading any payload.
                read(Scan { root, schema: fields, projection: columns }, self.prune.as_ref())
            }
            Source::Aligned { layout, read } => match layout.open(&schema, columns, read) {
                Ok(input) => input,
                Err(e) => return error(schema, e),
            },
            Source::Pipeline { input, .. } => {
                let opened = input.lock().map_err(|_| invalid("SQL pipeline state poisoned"));
                match opened.and_then(|mut input| input.open(&ctx)).and_then(|opened| self.project(opened)) {
                    Ok(input) => input,
                    Err(e) => return error(schema, e),
                }
            }
        };
        let batches = stream.map(move |batch| {
            types::rebind(batch.map_err(external)?, &schema, &types::Mode::Native).map_err(external)
        });
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), batches))
    }
}

fn external(e: tl_core::Error) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}
fn error(schema: SchemaRef, err: tl_core::Error) -> SendableRecordBatchStream {
    Box::pin(RecordBatchStreamAdapter::new(schema, stream::once(async move { Err(external(err)) })))
}
