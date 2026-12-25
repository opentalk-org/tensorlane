//! Session methods for outer-boundary operations: schema discovery,
//! changefeeds, direct blob ingress/signing, continuous runs, telemetry,
//! online services, and scoped app secrets.
use super::{Item, Operation, Reply, Responses, Session, control, receive};
use std::io::Read;
use tl_api::{
    BlobPutRequest, BlobReceipt, BlobSignRequest, BlobUploadGrant, CommitDelta, ContinuousRun,
    OnlineServiceStats, ProjectSchema, RunInfo, Secrets, SignedMedia, SubscribeRequest, TelemetryReport,
    Tokens,
};
use tl_core::{Result, invalid, runtime};
use tl_run::CommitId;

/// Result of initiating a direct blob upload. Local stores return a receipt
/// after streaming payload frames; hosted coordinators may return a presigned
/// direct-to-storage upload grant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BlobUpload {
    Stored(BlobReceipt),
    Grant(BlobUploadGrant),
}

/// Cursor-based table changefeed subscription. Dropping cancels this stream only.
pub struct Changefeed(Responses);

impl Changefeed {
    pub async fn next(&mut self) -> Result<Option<CommitDelta>> {
        match self.0.next().await? {
            None => Ok(None),
            Some(Item::Control(Reply::Delta(delta))) => Ok(Some(*delta)),
            Some(_) => Err(invalid("unexpected changefeed response")),
        }
    }
}

impl Session {
    pub async fn schema(&self, branch: String, commit: Option<CommitId>) -> Result<ProjectSchema> {
        let mut responses = self.request(Operation::Schema { branch, commit }).await?;
        let Some(Item::Control(Reply::Schema(schema))) = responses.next().await? else {
            return Err(invalid("missing schema response"));
        };
        responses.end("unexpected schema response").await?;
        Ok(*schema)
    }

    pub async fn subscribe(&self, request: SubscribeRequest) -> Result<Changefeed> {
        Ok(Changefeed(self.request(Operation::Subscribe(request)).await?))
    }

    pub async fn put_blob(&self, request: BlobPutRequest, input: impl Read) -> Result<BlobUpload> {
        let mut responses = self.request(Operation::BlobPut(request)).await?;
        if self.hosted {
            let Some(Item::Control(reply)) = responses.next().await? else {
                return Err(invalid("missing blob upload response"));
            };
            responses.end("unexpected blob upload response").await?;
            return match reply {
                Reply::BlobGrant(grant) => Ok(BlobUpload::Grant(*grant)),
                Reply::Blob(receipt) => Ok(BlobUpload::Stored(*receipt)),
                _ => Err(invalid("unexpected blob upload response")),
            };
        }
        let lane = responses.lane.as_ref().ok_or_else(|| runtime("missing blob upload channel"))?;
        tokio::select! {
            biased;
            packet = receive(lane) => {
                let frame = packet?;
                return match control(&frame)? {
                    Reply::Failed(error) => Err(error),
                    _ => Err(invalid("premature blob upload response")),
                };
            }
            result = super::edit::upload(lane, input) => result?,
        }
        let Some(Item::Control(Reply::Blob(receipt))) = responses.next().await? else {
            return Err(invalid("missing blob receipt"));
        };
        responses.end("unexpected blob receipt response").await?;
        Ok(BlobUpload::Stored(*receipt))
    }

    pub async fn sign_blob(&self, request: BlobSignRequest) -> Result<SignedMedia> {
        let mut responses = self.request(Operation::BlobSign(request)).await?;
        let Some(Item::Control(Reply::SignedMedia(media))) = responses.next().await? else {
            return Err(invalid("missing signed media response"));
        };
        responses.end("unexpected signed media response").await?;
        Ok(*media)
    }

    pub async fn run_continuous(&self, request: ContinuousRun) -> Result<RunInfo> {
        self.stage_source(&request.run.plan).await?;
        let mut responses =
            self.request(Operation::RunContinuous(Box::new(request.with(Into::into)))).await?;
        let Some(Item::Control(Reply::Run(info))) = responses.next().await? else {
            return Err(invalid("missing continuous run response"));
        };
        responses.end("duplicate continuous run response").await?;
        Ok(*info)
    }

    pub async fn telemetry(&self) -> Result<TelemetryReport> {
        let mut responses = self.request(Operation::Telemetry).await?;
        let Some(Item::Control(Reply::Telemetry(report))) = responses.next().await? else {
            return Err(invalid("missing telemetry response"));
        };
        responses.end("unexpected telemetry response").await?;
        Ok(*report)
    }

    pub async fn online_services(&self) -> Result<Vec<OnlineServiceStats>> {
        let mut responses = self.request(Operation::OnlineServices).await?;
        let Some(Item::Control(Reply::OnlineServices(services))) = responses.next().await? else {
            return Err(invalid("missing online services response"));
        };
        responses.end("unexpected online services response").await?;
        Ok(services)
    }

    pub async fn tokens(&self, request: Tokens) -> Result<Reply> {
        self.answer(Operation::Tokens(request)).await
    }

    /// The names of the project's secrets, or none after a change.
    pub async fn secrets(&self, request: Secrets) -> Result<Vec<String>> {
        let mut responses = self.request(Operation::Secrets(request)).await?;
        let names = match responses.next().await? {
            Some(Item::Control(Reply::Secrets(names))) => names,
            None => return Ok(Vec::new()),
            _ => return Err(invalid("unexpected secrets response")),
        };
        responses.end("unexpected secrets response").await?;
        Ok(names)
    }

    async fn answer(&self, operation: Operation) -> Result<Reply> {
        let mut responses = self.request(operation).await?;
        let Some(Item::Control(reply)) = responses.next().await? else {
            return Err(invalid("missing response"));
        };
        responses.end("unexpected response").await?;
        Ok(reply)
    }
}
