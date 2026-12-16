//! Connect a node's session, validated inputs and SQL view to one driver.
use tl_core::Result;
use tl_exec::{Driver, Progress, Report, Task, WorkerCall};
use tl_job::JobAssignment;
use tl_node::{WorkerPool, WorkerProfile};
use tl_sql::View;

/// Acquire and use the session for the same assignment. The session cannot
/// escape to a later job. Pool selection and validation stay with the node.
pub async fn execute_compute<P: WorkerPool>(
    job: &JobAssignment,
    abi: String,
    pool: &P,
    driver: &impl Driver,
    sql: &impl View,
    progress: &mut impl Progress,
) -> Result<Report>
where
    P::Session: WorkerCall,
{
    let (profile, work) = WorkerProfile::from_compute(job, abi)?;
    let mut worker = pool.acquire(&job.lease, profile).await?;
    let task = Task { operation: &work.operation, stage: &work.stage, units: &work.units };
    driver.execute(task, |spec, inputs| sql.view(spec, inputs), &mut worker, progress).await
}
