use crate::{EditBatch, Editable, StagedEdit, Store, SyncStore, TransferTarget};
use arrow_array::RecordBatch;
use futures::{Stream, future::BoxFuture};
use tl_assign::{ActorLog, BlobRequest, EditGrant, JobAccess, JobBase, JobGrant, SliceWriter, Upload};
use tl_catalog::ResolvedTable;
use tl_core::{Hash, Result};
use tl_graph::{OpNode, Schema, TargetPort};
use tl_history::Schemas;
use tl_owner::{Edit, Head};
use tl_pack::{Outbound, ReadGrant, VerifyPack};
use tl_run::{Caller, CommitId, GitRun, Origin, Preview, SourcePack};
use tl_storage::ObjectStore;
use tl_table::IssuedGrants;
use tl_work::UnitKey;

impl<S: ObjectStore> Editable for Store<S> {
    fn blob_grants(&self, source: &IssuedGrants, hashes: &[String]) -> Result<Vec<Option<ReadGrant>>> {
        self.jobs().blob_grants(source, hashes)
    }
    fn call_states(
        &self,
        commit: &str,
        calls: &[(tl_graph::NodeId, tl_graph::ActorId)],
    ) -> Result<Vec<tl_history::GrantedState>> {
        self.history().call_states(commit, calls)
    }
    async fn receive_state(&self, state: tl_history::GrantedState) -> Result<tl_history::CopiedState> {
        self.history().receive_state(state).await
    }
    async fn materialize(
        &self,
        namespace: tl_core::Hash,
        dependency: Option<(Origin, String)>,
        schema: Schema,
        input: impl Stream<Item = Result<RecordBatch>> + Send,
        request: &mut BlobRequest<'_>,
    ) -> Result<tl_core::Hash> {
        self.jobs().materialize(namespace, dependency, schema, input, request).await
    }
    async fn stage_edit<T: Into<EditBatch> + Send>(
        &self,
        head: Head,
        target: TargetPort,
        schema: Schema,
        change: Edit<impl Stream<Item = Result<T>> + Send>,
    ) -> Result<StagedEdit> {
        self.jobs().stage_edit(head, target, schema, change).await
    }
    fn publish_edit(&self, edit: StagedEdit, source: GitRun) -> Result<CommitId> {
        self.jobs().publish_edit(edit, source)
    }
    async fn edit(&self, head: Head, target: TargetPort, change: Edit<RecordBatch>) -> Result<CommitId> {
        self.jobs().edit(head, target, change).await
    }
}

impl<S: ObjectStore + Clone + 'static> SyncStore for Store<S> {
    fn export(&self, origin: Origin, sign: bool) -> Result<(SourcePack, Outbound, Vec<ReadGrant>)> {
        self.jobs().export(origin, sign)
    }
    fn commit_push<'a>(
        &'a self,
        target: TransferTarget,
        pack: SourcePack,
        schemas: Schemas,
        upload: Upload<'a>,
        verify: Box<dyn FnOnce(VerifyPack) -> BoxFuture<'a, Result<()>> + Send + 'a>,
    ) -> BoxFuture<'a, Result<String>> {
        self.jobs().commit_push(target, pack, schemas, upload, verify)
    }
}

impl<S> Store<S> {
    /// Lease one unit of `node` to a worker under the checked head.
    pub fn grant_job<'a>(
        &self,
        head: &Head,
        run: &str,
        node: &OpNode,
        unit: &UnitKey,
        inputs: impl Fn(&str) -> Option<&'a ResolvedTable>,
        base: Option<JobBase<'_>>,
    ) -> Result<(JobGrant, JobAccess<S>)>
    where
        Self: Clone,
    {
        JobAccess::grant(self.clone().owner, head, run, node, unit, inputs, base)
    }
    /// Grant a single active writer for one authorized actor handle.
    pub fn grant_actor(
        &self,
        caller: &Caller,
        head: &Head,
        actor: &str,
        lifetime: &str,
        source: &Preview,
        run: &str,
    ) -> Result<ActorLog<S>>
    where
        Self: Clone,
    {
        ActorLog::grant(self.clone().owner, caller, head, actor, lifetime, source, run)
    }
    /// Accept a streamed edit of one editable table under the checked head.
    pub fn edit_grant(
        self,
        head: Head,
        target: TargetPort,
        schema: Schema,
        action: Edit<()>,
    ) -> EditGrant<S> {
        EditGrant::new(self.owner, head, target, schema, action)
    }
    /// Collect the blocks of a table fetched from another store.
    pub fn slice_writer(self, namespace: Hash) -> SliceWriter<S> {
        SliceWriter::new(self.owner, namespace)
    }
}
