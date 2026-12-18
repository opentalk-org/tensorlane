//! Run both SQL handoffs with an identity SELECT and a lazy Arrow source.
use super::{Calls, Joined, Metadata, Types, caller, project, ready};
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use futures_core::{Stream, stream::BoxStream};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use tl_api::Query;
use tl_core::{Error, Result};
use tl_graph::SqlSpec;
use tl_run::StoreId;
use tl_sql::{CatalogView, InputSchema};
use tl_sql::{Engine, View};
use tl_store::ArtifactReader;
use tl_work::Scan;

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
        let root = self.manifest.nodes[node].tables[""].root.as_ref().unwrap();
        assert_eq!(scan.root, &root.content);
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
        views: &[CatalogView],
        read: impl Fn(Scan<'_>) -> B + Send + Sync + 'static,
    ) -> Result<Self::Output>
    where
        B: Stream<Item = Result<RecordBatch>> + Send + 'static,
    {
        assert_eq!(request.statement, "SELECT value FROM items");
        let view = &views[0];
        let (root, schema) = &view.tables["items"];
        let stream = read(Scan { root, projection: &[0], schema: &schema.fields });
        Ok(Box::pin(stream))
    }
}

impl View for Identity {
    type Output = BoxStream<'static, Result<RecordBatch>>;
    fn view(
        &self,
        spec: &SqlSpec,
        mut inputs: Vec<(impl Into<InputSchema>, impl Stream<Item = Result<RecordBatch>> + Send + 'static)>,
    ) -> Result<Self::Output> {
        assert_eq!(spec.query, "SELECT value FROM $in0");
        assert_eq!(inputs.len(), 1);
        Ok(Box::pin(inputs.remove(0).1))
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
    let table = &base.nodes[&base.targets[0].node].tables[""];
    let mut views = [CatalogView {
        store: StoreId("other".into()),
        commit: base.id.clone(),
        alias: None,
        tables: tl_core::Map::from([(
            "items".into(),
            (table.root.as_ref().unwrap().content.clone(), table.schema.clone().into()),
        )]),
    }];
    let request = Query { statement: "SELECT value FROM items".into(), parameters: Default::default() };
    let denied = ready(tl_cli::query(&owner, &user, request.clone(), &views, &Identity, &reader));
    assert!(matches!(denied, Err(Error::PermissionDenied(_))));
    calls.expect(&[]);
    views[0].store = user.store.clone();
    reader.id = StoreId("another".into());
    let wrong = ready(tl_cli::query(&owner, &user, request.clone(), &views, &Identity, &reader));
    assert!(matches!(wrong, Err(Error::PermissionDenied(_))));
    calls.expect(&[]);
    reader.id = user.store.clone();
    let result = ready(tl_cli::query(&owner, &user, request, &views, &Identity, &reader))?;
    let mut cx = Context::from_waker(Waker::noop());
    let spec = SqlSpec {
        system_inputs: Default::default(),
        query: "SELECT value FROM $in0".into(),
        incremental: false,
        mask: false,
        columns: vec![vec!["value".into()]],
    };
    let mut stream = Identity.view(&spec, vec![(table.schema.clone(), result)])?;
    calls.expect(&["scan"]);
    let Poll::Ready(Some(batch)) = stream.as_mut().poll_next(&mut cx) else { panic!("expected batch") };
    assert_eq!(batch?.num_rows(), 2);
    drop(stream);
    calls.expect(&["poll"]);
    Ok(())
}

#[tokio::test]
async fn execute_the_frontends_compiled_view() -> Result<()> {
    let mut repo = tl_source::InMemoryVfs::default();
    repo.add("orders.tlane", "let data=[4,7] let out=sql`SELECT value + ${2} AS adjusted FROM ${data}`");
    let compiled = tl_lang::Frontend::new(tl_sql::validate_view).compile(&repo)?;
    let table = &compiled.names.tables["orders.tlane:out"];
    let node = &compiled.graph.nodes[&table.row.node];
    let tl_graph::OpKind::Sql(spec) = &node.kind else { panic!("expected SQL") };
    let input = compiled.names.tables["orders.tlane:data"].schema.clone();
    let mut rows =
        tl_sql::DataFusion::new(1 << 20, 1)?.view(spec, vec![(input, Rows(Calls::default(), false))])?;
    assert_eq!(rows.schema().field(0).name(), &table.schema[0].name);
    let batch = std::future::poll_fn(|cx| Pin::new(&mut rows).poll_next(cx)).await.unwrap();
    assert_eq!(batch?.column(0).as_ref(), &Int64Array::from(vec![6, 9]));
    Ok(())
}
