//! Run both SQL handoffs with an identity SELECT and a lazy Arrow source.
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use futures_core::{Stream, stream::BoxStream};
use serde_json::{Value, from_str, from_value};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};
use tl_core::Result;
use tl_graph::{InputRef, PortRef, SourceMap, SqlSpec};
use tl_run::{ArtifactId, StoreId};
use tl_sql::{CatalogView, Engine, Query, View};
use tl_store::{ArtifactReader, CommitManifest};
use tl_work::{ResolvedGraph, Scan};

struct Reader {
    polls: Arc<AtomicUsize>,
    artifact: ArtifactId,
}

struct Rows(Arc<AtomicUsize>);
impl Stream for Rows {
    type Item = Result<RecordBatch>;
    fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.0.fetch_add(1, Ordering::Relaxed) != 0 {
            return Poll::Ready(None);
        }
        let values: ArrayRef = Arc::new(Int64Array::from(vec![4, 7]));
        Poll::Ready(Some(Ok(RecordBatch::try_from_iter([("value", values)]).unwrap())))
    }
}

impl ArtifactReader for Reader {
    type Stream = Rows;
    fn scan(&self, scan: Scan<'_>) -> Rows {
        assert_eq!(scan.artifacts, std::slice::from_ref(&self.artifact));
        assert_eq!(scan.projection, [0]);
        assert_eq!(scan.schema[0].name, "value");
        Rows(Arc::clone(&self.polls))
    }
}

struct Identity;

impl Engine for Identity {
    type Output = BoxStream<'static, Result<RecordBatch>>;
    async fn query<B>(
        &self,
        request: Query,
        views: &[CatalogView<'_>],
        read: impl Fn(Scan<'_>) -> B + Send + Sync,
    ) -> Result<Self::Output>
    where
        B: Stream<Item = Result<RecordBatch>> + Send + 'static,
    {
        assert_eq!(request.statement, "SELECT value FROM items");
        let view = &views[0];
        let node = &view.names.tables["items"].row.node;
        let table = &view.graph.nodes[node].tables[""];
        let chunk = &table.chunks[0];
        let stream = read(Scan {
            artifacts: chunk.artifact.as_slice(),
            projection: &[0],
            schema: &table.schema,
            mask: chunk.mask.as_ref(),
        });
        Ok(Box::pin(stream))
    }
}

impl View for Identity {
    type Output = BoxStream<'static, Result<RecordBatch>>;
    fn view(
        &self,
        spec: &SqlSpec,
        mut inputs: Vec<impl Stream<Item = Result<RecordBatch>> + Send + 'static>,
    ) -> Self::Output {
        assert_eq!(spec.query, "SELECT value FROM $in0");
        assert_eq!(inputs.len(), 1);
        Box::pin(inputs.remove(0))
    }
}

#[test]
fn bound_query_and_pipeline_view_only_read_on_demand() -> Result<()> {
    let fixture: Value = from_str(include_str!("../../../contracts/planning/cached.json")).unwrap();
    let base: CommitManifest = from_value(fixture["base"].clone()).unwrap();
    let row = InputRef { node: base.targets[0].node.clone(), ..Default::default() };
    let chunk = &base.nodes[&row.node].tables[""].chunks[0];
    let reader = Reader { polls: Arc::default(), artifact: chunk.artifact.clone().unwrap() };
    let mut names = SourceMap::default();
    names.tables.insert("items".into(), PortRef { row, ..Default::default() });
    let views = [CatalogView {
        store: &StoreId("demo".into()),
        commit: &base.id,
        graph: &ResolvedGraph { nodes: base.nodes },
        names: &names,
    }];
    let request = Query { statement: "SELECT value FROM items".into(), parameters: Default::default() };
    let mut query = pin!(Identity.query(request, &views, |scan| reader.scan(scan)));
    let mut cx = Context::from_waker(Waker::noop());
    let Poll::Ready(result) = query.as_mut().poll(&mut cx) else { panic!("query suspended") };
    let spec = SqlSpec {
        query: "SELECT value FROM $in0".into(),
        incremental: false,
        mask: false,
        columns: vec![vec!["value".into()]],
    };
    let mut stream = Identity.view(&spec, vec![result?]);
    assert_eq!(reader.polls.load(Ordering::Relaxed), 0);
    let Poll::Ready(Some(batch)) = stream.as_mut().poll_next(&mut cx) else { panic!("expected batch") };
    assert_eq!(batch?.num_rows(), 2);
    drop(stream);
    assert_eq!(reader.polls.load(Ordering::Relaxed), 1);
    Ok(())
}
