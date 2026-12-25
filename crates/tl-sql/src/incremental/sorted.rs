//! Read one SQL input in partition-key order through DataFusion's external
//! sort, which spills within the assignment's memory pool and disk budget.
//! A trailing ordinal keeps rows with equal keys in encounter order, the
//! order both the dense path and a fresh query see.
use super::{
    Input,
    buckets::{Key, extractor},
};
use arrow_array::{Array, Int64Array, RecordBatch};
use datafusion::{
    arrow::{
        compute::SortOptions,
        datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef},
    },
    common::DataFusionError,
    execution::{SendableRecordBatchStream, SessionState, TaskContext},
    physical_expr::{LexOrdering, PhysicalSortExpr, expressions::Column},
    physical_plan::{
        ExecutionPlan,
        sorts::sort::SortExec,
        stream::RecordBatchStreamAdapter,
        streaming::{PartitionStream, StreamingTableExec},
    },
};
use futures::{StreamExt, TryStreamExt, stream};
use std::{
    cmp::Ordering,
    fmt,
    sync::{Arc, Mutex},
};
use tl_core::{Error, Result, invalid, runtime};

const ORDINAL: &str = "__tl_sql_key_ordinal";

/// One exact key. `None` in a [`Value`] is SQL NULL.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Owned {
    Number(i64),
    Bytes(Vec<u8>),
}
pub(super) type Value = Option<Owned>;

impl Owned {
    fn of(key: Key<'_>) -> Self {
        match key {
            Key::Number(n) => Self::Number(n),
            Key::Bytes(b) => Self::Bytes(b.to_vec()),
        }
    }

    fn matches(&self, key: &Key<'_>) -> bool {
        match (self, key) {
            (Self::Number(a), Key::Number(b)) => a == b,
            (Self::Bytes(a), Key::Bytes(b)) => a.as_slice() == *b,
            _ => false,
        }
    }

    /// The stable content rank shared with the dense buckets. Partition
    /// boundaries depend on it, never on positions, so an edit elsewhere in
    /// the table cannot move them.
    pub fn rank(&self) -> u64 {
        match self {
            Self::Number(n) => Key::Number(*n).rank(),
            Self::Bytes(b) => Key::Bytes(b).rank(),
        }
    }
}

/// The query's leading ORDER BY direction, which is also the partition order.
#[derive(Clone, Copy)]
pub(super) struct Order {
    pub descending: bool,
    pub nulls_first: bool,
}

impl Order {
    pub fn cmp(&self, a: &Value, b: &Value) -> Ordering {
        match (a, b) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) if self.nulls_first => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (Some(_), None) => self.cmp(b, a).reverse(),
            (Some(a), Some(b)) if self.descending => b.cmp(a),
            (Some(a), Some(b)) => a.cmp(b),
        }
    }
}

/// DataFusion may open a scan once. The input stream moves into the plan.
struct Once {
    schema: SchemaRef,
    input: Mutex<Option<SendableRecordBatchStream>>,
}

impl fmt::Debug for Once {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("KeyPartitionInput")
    }
}

impl PartitionStream for Once {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        if let Some(input) = self.input.lock().ok().and_then(|mut input| input.take()) {
            return input;
        }
        let error = DataFusionError::Execution("SQL key partition input opened twice".into());
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream::once(async { Err(error) })))
    }
}

/// A sorted input positioned at its next unread row.
pub(super) struct Cursor {
    sorted: SendableRecordBatchStream,
    page: Option<Arc<RecordBatch>>,
    row: usize,
    key: usize,
    width: usize,
}

impl Cursor {
    pub fn open(
        state: &SessionState,
        fields: SchemaRef,
        input: Input,
        key: usize,
        order: Order,
    ) -> Result<Self> {
        let width = fields.fields().len();
        let name = fields.fields().get(key).ok_or(Error::PlanStale)?.name().clone();
        let mut columns = fields.fields().to_vec();
        columns.push(Arc::new(Field::new(ORDINAL, DataType::Int64, false)));
        let schema = Arc::new(ArrowSchema::new(columns));
        let numbered = {
            let schema = schema.clone();
            let mut next = 0i64;
            input.map(move |page| {
                let page = page?;
                let rows = i64::try_from(page.num_rows()).map_err(runtime)?;
                let mut columns = page.columns().to_vec();
                columns.push(Arc::new(Int64Array::from_iter_values(next..next + rows)));
                next += rows;
                RecordBatch::try_new(schema.clone(), columns).map_err(runtime)
            })
        };
        let numbered = numbered.map_err(|e| DataFusionError::External(Box::new(e)));
        let input = Box::pin(RecordBatchStreamAdapter::new(schema.clone(), numbered));
        let once = Once { schema: schema.clone(), input: Mutex::new(Some(input)) };
        let scan = StreamingTableExec::try_new(schema, vec![Arc::new(once)], None, [], false, None)
            .map_err(crate::engine::execution_error)?;
        let options = SortOptions { descending: order.descending, nulls_first: order.nulls_first };
        let ordering = LexOrdering::new([
            PhysicalSortExpr::new(Arc::new(Column::new(&name, key)), options),
            PhysicalSortExpr::new(Arc::new(Column::new(ORDINAL, width)), SortOptions::default()),
        ])
        .ok_or_else(|| invalid("empty SQL key ordering"))?;
        let sorted = SortExec::new(ordering, Arc::new(scan))
            .execute(0, state.task_ctx())
            .map_err(crate::engine::execution_error)?;
        Ok(Self { sorted, page: None, row: 0, key, width })
    }

    /// Position at an unread row. False once the input is exhausted.
    async fn fill(&mut self) -> Result<bool> {
        while self.page.as_ref().is_none_or(|page| self.row >= page.num_rows()) {
            let Some(page) = self.sorted.try_next().await.map_err(crate::engine::execution_error)? else {
                self.page = None;
                return Ok(false);
            };
            let page = page.project(&(0..self.width).collect::<Vec<_>>()).map_err(runtime)?;
            self.page = Some(Arc::new(page));
            self.row = 0;
        }
        Ok(true)
    }

    pub async fn peek(&mut self) -> Result<Option<Value>> {
        if !self.fill().await? {
            return Ok(None);
        }
        let page = self.page.as_ref().ok_or(Error::PlanStale)?;
        let array = page.column(self.key);
        if array.is_null(self.row) {
            return Ok(Some(None));
        }
        Ok(Some(Some(Owned::of(extractor(array.as_ref())?(self.row)))))
    }

    /// The next contiguous rows equal to `value` within one sorted page, as
    /// `(page, start, len, bytes, at_end)`. `at_end` is true only when the run
    /// reached the end of the current page and may continue on the next page.
    pub async fn next_run(
        &mut self,
        value: &Value,
    ) -> Result<Option<(Arc<RecordBatch>, usize, usize, usize, bool)>> {
        if !self.fill().await? {
            return Ok(None);
        }
        let page = self.page.as_ref().ok_or(Error::PlanStale)?;
        let array = page.column(self.key);
        let key = extractor(array.as_ref())?;
        let same = |row: usize| match value {
            None => array.is_null(row),
            Some(owned) => array.is_valid(row) && owned.matches(&key(row)),
        };
        let mut end = self.row;
        while end < page.num_rows() && same(end) {
            end += 1;
        }
        if end == self.row {
            return Ok(None);
        }
        let start = self.row;
        let bytes = super::buckets::slice_bytes(page, start, end)?;
        self.row = end;
        Ok(Some((page.clone(), start, end - start, bytes, end == page.num_rows())))
    }

    /// Single-side fast path: peek the next key and take its contiguous run
    /// within the current page in one lock acquisition and one downcast.
    pub async fn next_key(&mut self) -> Result<Option<(Value, Arc<RecordBatch>, usize, usize, usize, bool)>> {
        if !self.fill().await? {
            return Ok(None);
        }
        let page = self.page.as_ref().ok_or(Error::PlanStale)?;
        let array = page.column(self.key);
        let start = self.row;
        let (value, end) = if array.is_null(start) {
            let mut end = start + 1;
            while end < page.num_rows() && array.is_null(end) {
                end += 1;
            }
            (None, end)
        } else {
            let key = extractor(array.as_ref())?;
            let first = key(start);
            let mut end = start + 1;
            while end < page.num_rows() && array.is_valid(end) && key(end) == first {
                end += 1;
            }
            (Some(Owned::of(first)), end)
        };
        let bytes = super::buckets::slice_bytes(page, start, end)?;
        self.row = end;
        Ok(Some((value, page.clone(), start, end - start, bytes, end == page.num_rows())))
    }
}
