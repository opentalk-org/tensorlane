//! How much a stage reserves, and which part of it uses how much of that.
use tl_core::{Error, Result, invalid};
use tl_graph::{InputSpec, InvocationScope, OpKind};
use tl_types::{TargetKey, WorkUnit};

use crate::process::RETAINED;
use crate::stage::{InputSource, Operator, StageSpec};
use crate::{AdmissionBudget, WorkerConfig};

const MIB: u64 = 1 << 20;
/// Reserved for a stage that names no memory.
const PLAIN: u64 = 16 * MIB;
const QUERY: u64 = 256 * MIB;
/// Row groups of a Parquet file are fetched whole, as far as they fit.
const PARQUET: u64 = 256 * MIB;
/// A query cannot sort or join with less.
const LEAST_QUERY: u64 = 32 * MIB;
/// Memory of this process that serves one worker process.
const HOST: u64 = 32 * MIB;
/// Most RAM for arguments that wait for each other.
const WAITING: u64 = 64 * MIB;
/// Most disk for a stage that needs some and names none.
const DISK: u64 = 8 << 30;
/// Most worker processes of one unit.
const PROCESSES: u32 = 64;

/// The limits of one user of a reservation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Share {
    pub ram: u64,
    pub disk: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Budget {
    pub reserved: AdmissionBudget,
    /// Worker processes that share the calls of the unit.
    pub(super) processes: u32,
    /// Output that waits for the store.
    pub(super) tee: Share,
    /// Arguments that wait for slower ones. Each shuffled input and the calls together have one share.
    pub(super) waiting: Share,
    pub(super) query: Share,
    pub(super) blobs: Share,
    /// RAM for the parts of a Parquet file on their way to the output.
    pub(super) file: u64,
}

/// Whether the stage reads or writes blobs.
pub(super) fn has_blobs(spec: &StageSpec) -> bool {
    let op = &spec.operation;
    let read = op.value_slots().any(|slot| {
        let input = &op.inputs[slot];
        let schema = spec.inputs.get(&TargetKey::from(input.target())).map(|table| &table.schema);
        let schema = schema.or(spec.upstream_schema.as_ref());
        let field = schema.zip(input.column).and_then(|(schema, column)| schema.get(column));
        field.is_some_and(|field| field.ty.contains_blob())
    });
    read || op.outputs.values().flatten().any(|field| field.ty.contains_blob())
}

/// `one` for each of `count` processes.
fn times(one: AdmissionBudget, count: u32) -> AdmissionBudget {
    AdmissionBudget {
        cpu_millis: one.cpu_millis.saturating_mul(count),
        ram_bytes: one.ram_bytes.saturating_mul(count.into()),
        gpu_millis: one.gpu_millis.saturating_mul(count),
        vram_bytes: one.vram_bytes.saturating_mul(count.into()),
        disk_bytes: one.disk_bytes.saturating_mul(count.into()),
    }
}

/// How many processes the operation asks for, as far as this node has room for all of them.
fn processes(spec: &StageSpec, one: AdmissionBudget, node: &AdmissionBudget) -> Result<u32> {
    let wanted = match (&spec.operator, spec.operation.hints.get("replicas")) {
        (Some(Operator::Process(_)), Some(count)) if spec.operation.replicable() => {
            count.parse::<u32>().map_err(|_| invalid(format!("invalid tune replicas = {count}")))?
        }
        _ => 1,
    };
    let fits = (1..=wanted.min(PROCESSES)).rev().find(|count| times(one, *count).fits_within(node));
    Ok(fits.unwrap_or(1))
}

/// Divide what `spec` reserves. The parts never add up to more than the whole, and what a stage needs but does
/// not name is added to its reservation.
pub(crate) fn plan(spec: &StageSpec, unit: &WorkUnit, config: &WorkerConfig) -> Result<Budget> {
    let (op, named) = (&spec.operation, spec.resources);
    let query = !matches!(op.kind, OpKind::Compute { .. } | OpKind::Input(_));
    let file = matches!(&op.kind, OpKind::Input(InputSpec::External { format, .. }) if format == "parquet");
    let process = match &spec.operator {
        Some(Operator::Process(process)) => process.memory_bytes(),
        _ => 0,
    };
    let most = config.budget.ram_bytes;
    let ram = match (named.ram_bytes, process) {
        (0, 0) if file => PARQUET.min(most),
        (0, 0) => if query { QUERY } else { PLAIN }.min(most),
        (ram, 0) if query => ram.max(LEAST_QUERY.min(most)),
        (ram, 0) => ram,
        (ram, process) => {
            let kept = if spec.operation.hints.contains_key("retries") { RETAINED } else { 0 };
            let needed = process.checked_add(HOST + kept);
            ram.max(needed.ok_or_else(|| Error::Planning("the memory of a worker process overflows".into()))?)
        }
    };
    let processes = processes(spec, AdmissionBudget { ram_bytes: ram, ..named }, &config.budget)?;
    let named = times(named, processes);
    let ram = ram.saturating_mul(processes.into());
    let host = ram - process.saturating_mul(processes.into());

    let (tees, blobs) = (unit.persist.durable(), has_blobs(spec));
    let shuffled = |source: &InputSource| matches!(source, InputSource::Shuffle { .. });
    let fans = spec.inputs.values().filter(|table| spec.call().is_some() && shuffled(&table.source)).count();
    let waits = spec
        .call()
        .is_some_and(|call| call.scope != InvocationScope::Row || spec.work.value_policy.is_some());
    let queues = fans as u64 + u64::from(waits);
    let users = u64::from(tees) + queues + u64::from(query) + u64::from(blobs);
    let (disk, each, spare) = match named.disk_bytes {
        // Output can wait for the store and a query for its error, but the others need a disk.
        0 => {
            let needing = queues + u64::from(blobs);
            let disk = if needing > 0 { (config.budget.disk_bytes / 8).min(DISK) } else { 0 };
            (disk, disk.checked_div(needing).unwrap_or_default(), 0)
        }
        disk => {
            let each = disk.checked_div(users).unwrap_or_default();
            (disk, each, each)
        }
    };
    let part = |used: bool, ram: u64, disk: u64| if used { Share { ram, disk } } else { Share::default() };
    let tee = part(tees, (host / 4).min(config.tee_ram_cap_bytes as u64), spare);
    let all_waiting = if queues > 0 { (host / 4).min(WAITING) } else { 0 };
    let blobs = part(blobs, host / 4, each);
    let rest = host - tee.ram - all_waiting - blobs.ram;
    Ok(Budget {
        reserved: AdmissionBudget { ram_bytes: ram, disk_bytes: disk, ..named },
        processes,
        tee,
        waiting: part(queues > 0, all_waiting.checked_div(queues).unwrap_or_default(), each),
        query: part(query, rest, spare),
        blobs,
        file: if file { rest } else { 0 },
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tl_core::Map;
    use tl_graph::{
        CallSpec, ComputeShape, Field, LineageId, OpNode, PersistMode, Runtime, Schema, SqlSpec, TypeSpec,
    };
    use tl_types::{StageWork, UnitKey, WorkKind, WorkVolume};

    use super::*;

    fn config() -> WorkerConfig {
        let budget = AdmissionBudget {
            cpu_millis: 4000,
            ram_bytes: 1 << 30,
            disk_bytes: 1 << 30,
            ..AdmissionBudget::default()
        };
        WorkerConfig::new("local", budget)
    }

    /// A stage without inputs that writes one column of type `ty`, and what it named.
    fn budget(kind: OpKind, ty: TypeSpec, named: AdmissionBudget) -> Budget {
        let schema: Schema = vec![Field::new("value", ty)];
        let op = OpNode {
            id: LineageId("op".into()),
            kind,
            op_hash: tl_core::digest("test", ["op"]),
            inputs: Map::new(),
            outputs: Map::from([(String::new(), schema)]),
            persist: PersistMode::Stored,
            actors: Vec::new(),
            hints: Map::new(),
        };
        let work = StageWork {
            node_id: op.id.clone(),
            canonical_op_hash: op.op_hash.clone(),
            work: WorkKind::Source,
            volume: WorkVolume::Exact { chunks: 1, rows_upper_bound: 1 },
            mask: Default::default(),
            row_filter: Default::default(),
            value_policy: None,
            answers: Vec::new(),
            sql_partitions: false,
        };
        let unit = WorkUnit {
            run_id: "run".into(),
            stage: "stage".into(),
            node: op.id.clone(),
            partition: 0,
            attempt: 1,
            unit_key: UnitKey("unit".into()),
            persist: PersistMode::Stored,
            inputs: Vec::new(),
            selected_parents: None,
            prefer_peers: Vec::new(),
        };
        let mut spec = StageSpec::new(Arc::new(op), work, "main");
        spec.resources = named;
        plan(&spec, &unit, &config()).unwrap()
    }

    fn query() -> OpKind {
        OpKind::Sql(SqlSpec {
            query: "SELECT 1 AS value".into(),
            incremental: false,
            volatile: false,
            mask: false,
            computed_filter: false,
            aligned: false,
            columns: Vec::new(),
            system_inputs: Default::default(),
            provenance: Map::new(),
        })
    }

    fn call(scope: InvocationScope) -> OpKind {
        let call = Box::new(CallSpec { scope, ..CallSpec::default() });
        OpKind::Compute { shape: ComputeShape::Map1To1, runtime: Runtime::Rust, call }
    }

    #[test]
    fn the_parts_never_exceed_the_reservation() {
        let parquet = InputSpec::External { format: "parquet".into(), uri: "rows.parquet".into() };
        let kinds =
            [query(), call(InvocationScope::Row), call(InvocationScope::Global), OpKind::Input(parquet)];
        for kind in kinds {
            for ty in [TypeSpec::Int, TypeSpec::Blob] {
                for (ram_bytes, disk_bytes) in [(0, 0), (1, 1), (3 << 20, 0), (1 << 30, 1 << 30), (0, 100)] {
                    let named = AdmissionBudget { ram_bytes, disk_bytes, ..AdmissionBudget::default() };
                    let budget = budget(kind.clone(), ty.clone(), named);
                    let Budget { reserved, processes: _, tee, waiting, query, blobs, file } = budget;
                    let parts = [tee, waiting, query, blobs];
                    assert!(
                        parts.iter().map(|part| part.ram).sum::<u64>() + file <= reserved.ram_bytes,
                        "{budget:?}"
                    );
                    assert!(
                        parts.iter().map(|part| part.disk).sum::<u64>() <= reserved.disk_bytes,
                        "{budget:?}"
                    );
                    assert!(named.fits_within(&reserved) && reserved.fits_within(&config().budget));
                }
            }
        }
    }

    #[test]
    fn only_as_many_processes_as_the_node_has_room_for() {
        let one = AdmissionBudget { cpu_millis: 1500, ..AdmissionBudget::default() };
        let node = config().budget;
        let fits = |count| times(one, count).fits_within(&node);
        assert!(fits(2) && !fits(3));
    }

    #[test]
    fn unnamed_needs_are_reserved_too() {
        let plain = AdmissionBudget::default();
        assert_eq!(budget(query(), TypeSpec::Int, plain).reserved.ram_bytes, QUERY);
        let small = AdmissionBudget { ram_bytes: 1, ..plain };
        assert_eq!(budget(query(), TypeSpec::Int, small).reserved.ram_bytes, LEAST_QUERY);
        // Arguments that wait and blobs go to disk, plain rows do not.
        let disk = |kind, ty| budget(kind, ty, plain).reserved.disk_bytes;
        assert_eq!(disk(call(InvocationScope::Row), TypeSpec::Int), 0);
        assert_eq!(disk(call(InvocationScope::Global), TypeSpec::Int), config().budget.disk_bytes / 8);
        assert_eq!(disk(call(InvocationScope::Row), TypeSpec::Blob), config().budget.disk_bytes / 8);
    }
}
