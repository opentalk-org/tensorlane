//! Keep a first-time dependency download outside run admission. A fresh
//! proposal must reproduce the plan and all its upstream identities.
use super::{Item, Operation, Reply, Result, Session, invalid};
use tl_core::Error;

impl Session {
    pub async fn run(&self, mut request: tl_api::Run) -> Result<tl_api::RunInfo> {
        self.stage_source(&request.plan).await?;
        if let Some(seed) = &request.plan.selection.from_ref
            && seed.contains(':')
        {
            self.materialize(seed, None, None, false).await?;
        }
        if self.hosted {
            return self.submit_run(Operation::Run(Box::new(request.with(Into::into)))).await;
        }
        let mut responses = self.request(Operation::Run(Box::new(request.clone().with(Into::into)))).await?;
        let Some(Item::Control(reply)) = responses.next().await? else {
            return Err(invalid("missing admission response"));
        };
        responses.end("duplicate admission response").await?;
        match reply {
            Reply::Run(info) => Ok(*info),
            Reply::Downloads(origins, hash) if (1..=8).contains(&origins.len()) => {
                if hash.is_some()
                    && request.expected_plan_hash.as_ref().is_some_and(|h| Some(h) != hash.as_ref())
                {
                    return Err(Error::PlanStale);
                }
                for (name, origin) in origins {
                    self.materialize(&name, Some(origin), None, true).await?;
                }
                // Without a hash nothing was planned yet, only the origins are pinned.
                request.expected_plan_hash = hash.or(request.expected_plan_hash);
                self.submit_run(Operation::Run(Box::new(request.with(Into::into)))).await
            }
            _ => Err(Error::PlanStale),
        }
    }

    pub async fn retry(&self, request: tl_api::Retry) -> Result<tl_api::RunInfo> {
        self.submit_run(Operation::Retry(request)).await
    }

    async fn submit_run(&self, operation: Operation) -> Result<tl_api::RunInfo> {
        let mut responses = self.request(operation).await?;
        let Some(Item::Control(Reply::Run(info))) = responses.next().await? else {
            return Err(invalid("missing run response"));
        };
        responses.end("duplicate run response").await?;
        Ok(*info)
    }

    pub async fn cancel_run(&self, id: tl_run::RunId) -> Result<bool> {
        let mut responses = self.request(Operation::CancelRun(id)).await?;
        let Some(Item::Control(Reply::Cancelled(applied))) = responses.next().await? else {
            return Err(invalid("missing cancellation response"));
        };
        responses.end("duplicate cancellation response").await?;
        Ok(applied)
    }
}
