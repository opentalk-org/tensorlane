//! Run both SQL handoffs with an identity SELECT and a lazy Arrow source.
use super::{Calls, Joined, Metadata, Types, caller, project, ready};
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use futures_core::{Stream, stream::BoxStream};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use tl_catalog::{CatalogView, Query};
use tl_core::{Error, Result};
use tl_graph::{InputRef, PortRef, SourceMap, SqlSpec};
use tl_run::StoreId;
use tl_sql::{Engine, View};
use tl_store::ArtifactReader;
use tl_work::{ResolvedGraph, Scan};

pub(super) struct Rows(Calls, bool);
impl Stream for Rows {
    type Item = Result<RecordBatch>;
    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.record("poll");
        if std::mem::replace(&mut self.1, true) {
            return Poll::Ready(None);
        }
        let values: ArrayRef = Arc::new(Int64Array::from(vec![4, 7]));
        Poll::Ready(Some(Ok(RecordBatch::try_from_iter([("value", values)]).unwrap())))
    }
}

impl ArtifactReader for Metadata {
    type Stream = Rows;
    fn scan(&self, scan: Scan<'_>) -> Rows {
        self.calls.record("scan");
        let node = &self.manifest.targets[0].node;
        let chunk = &self.manifest.nodes[node].tables[""].chunks[0];
        assert_eq!(scan.artifacts, chunk.artifact.as_slice());
        assert_eq!(scan.projection, [0]);
        assert_eq!(scan.schema[0].name, "value");
        Rows(self.calls.clone(), false)
    }
}

pub(super) struct Identity;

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
    let calls = Calls::default();
    let user = caller();
    let catalog = Metadata::new(&calls);
    let mut reader = Metadata::new(&calls);
    let base = Arc::clone(&catalog.manifest);
    let (owner, _) = project(user.store.clone(), catalog, Joined(calls.clone()), Types(calls.clone()));
    let row = InputRef { node: base.targets[0].node.clone(), ..Default::default() };
    let mut names = SourceMap::default();
    names.tables.insert("items".into(), PortRef { row, ..Default::default() });
    let mut views = [CatalogView {
        store: &StoreId("other".into()),
        commit: &base.id,
        graph: &ResolvedGraph { nodes: base.nodes.clone() },
        names: &names,
    }];
    let request = Query { statement: "SELECT value FROM items".into(), parameters: Default::default() };
    let denied = ready(tl_cli::query(&owner, &user, request.clone(), &views, &Identity, &reader));
    assert!(matches!(denied, Err(Error::PermissionDenied(_))));
    calls.expect(&[]);
    views[0].store = &user.store;
    reader.id = StoreId("another".into());
    let wrong = ready(tl_cli::query(&owner, &user, request.clone(), &views, &Identity, &reader));
    assert!(matches!(wrong, Err(Error::PermissionDenied(_))));
    calls.expect(&[]);
    reader.id = user.store.clone();
    let result = ready(tl_cli::query(&owner, &user, request, &views, &Identity, &reader))?;
    let mut cx = Context::from_waker(Waker::noop());
    let spec = SqlSpec {
        query: "SELECT value FROM $in0".into(),
        incremental: false,
        mask: false,
        columns: vec![vec!["value".into()]],
    };
    let mut stream = Identity.view(&spec, vec![result]);
    calls.expect(&["scan"]);
    let Poll::Ready(Some(batch)) = stream.as_mut().poll_next(&mut cx) else { panic!("expected batch") };
    assert_eq!(batch?.num_rows(), 2);
    drop(stream);
    calls.expect(&["poll"]);
    Ok(())
}
