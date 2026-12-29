//! What the checker proves about the output of a successful call: each parent
//! exactly once in completion order, and emitted keys unique per parent.
use super::divide::{Eight, job, numbers};
use super::*;
use arrow_array::Float64Array;
use tl_exec::{CheckedOutput, worker_fields};
use tl_graph::TypeSpec;
use tl_types::{ValueMode, ValuePolicy};

/// Emits these frames in every call, whatever its input.
struct Frames(Vec<(Option<u64>, ArrayRef)>);
impl WorkerCall for Frames {
    async fn call(&mut self, inv: Invocation<'_>, out: &mut CheckedOutput<'_, impl Output>) -> Result<()> {
        let schema = Arc::new(Schema::new(worker_fields(&inv.outputs()[""])?));
        for (parent, column) in &self.0 {
            let batch = RecordBatch::try_new(schema.clone(), vec![column.clone()]).map_err(runtime)?;
            out.emit(Emission { group: None, batch, port: None, parent: *parent }).await?;
        }
        Ok(())
    }
    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn cancelled(&self) -> bool {
        false
    }
}

fn ints(values: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

/// Accepts rows in any order.
#[derive(Default)]
struct Arrivals(Vec<(Option<u64>, i64)>);
impl Output for Arrivals {
    fn completion_order(&self) -> bool {
        true
    }
    async fn emit(&mut self, item: Emission) -> Result<()> {
        self.0.push((item.parent, numbers(&[item.batch])[0]));
        Ok(())
    }
}

#[test]
fn completion_order_names_every_row_once() -> Result<()> {
    let run = |tags: [Option<u64>; 4]| {
        let mut worker = Frames(tags.iter().map(|tag| (*tag, ints(&[7]))).collect());
        let mut sink = Arrivals::default();
        let job = job(ComputeShape::Map1To1, None);
        ready(execute(job.task(), &Eight, &mut worker, &mut sink)).map(|_| sink.0.len())
    };
    assert_eq!(run([Some(2), Some(0), Some(3), Some(1)])?, 8);
    assert_eq!(run([None; 4])?, 8);
    // Regression: only the number of rows was checked.
    let repeated = run([Some(0), Some(0), Some(1), Some(2)]).unwrap_err();
    assert!(repeated.to_string().contains("repeated worker parent"), "{repeated}");
    assert!(run([Some(0), Some(1), Some(2), None]).is_err(), "an untagged row after tagged ones");
    assert!(run([None, Some(1), Some(2), Some(3)]).is_err(), "a tagged row after an untagged one");
    assert!(run([Some(0), Some(1), Some(2), Some(4)]).is_err(), "a parent outside the call");
    Ok(())
}

#[derive(Default)]
struct Children(usize);
impl Output for Children {
    async fn emit(&mut self, item: Emission) -> Result<()> {
        self.0 += item.batch.num_rows();
        Ok(())
    }
}

/// Four parents per page, with these frames for the first two.
fn expand(ty: TypeSpec, first: Vec<ArrayRef>, second: Vec<ArrayRef>, reuse: bool) -> Result<usize> {
    let mut job = job(ComputeShape::Expand1ToN, None);
    job.op.outputs.get_mut("").unwrap()[0].ty = ty;
    let OpKind::Compute { call, .. } = &mut job.op.kind else { panic!() };
    call.key = vec!["value".into()];
    if reuse {
        job.stage.value_policy = Some(ValuePolicy { probe: ValueMode::Force, fill: ValueMode::Force });
    }
    let empty = first[0].slice(0, 0);
    let mut frames: Vec<_> = first.into_iter().map(|column| (Some(0), column)).collect();
    frames.extend(second.into_iter().map(|column| (Some(1), column)));
    frames.extend([(Some(2), empty.clone()), (Some(3), empty)]);
    let mut sink = Children::default();
    ready(execute(job.task(), &Eight, &mut Frames(frames), &mut sink)).map(|_| sink.0)
}

#[test]
fn an_emitted_key_occurs_once_per_parent() -> Result<()> {
    let duplicate = |error: tl_core::Error| error.to_string().contains("duplicate emitted @key");
    for reuse in [false, true] {
        // Two parents may emit equal keys, in one frame or in several.
        assert_eq!(expand(TypeSpec::Int, vec![ints(&[1, 2]), ints(&[3])], vec![ints(&[2, 1])], reuse)?, 10);
        let within = expand(TypeSpec::Int, vec![ints(&[1, 2, 1])], vec![ints(&[5])], reuse);
        assert!(duplicate(within.unwrap_err()), "one frame, reuse={reuse}");
        let across = expand(TypeSpec::Int, vec![ints(&[5])], vec![ints(&[1, 2]), ints(&[3, 1])], reuse);
        assert!(duplicate(across.unwrap_err()), "two frames, reuse={reuse}");
    }
    // The rules of group keys: zeros are equal and NaN is no identity.
    let floats = |values: &[f64]| -> ArrayRef { Arc::new(Float64Array::from(values.to_vec())) };
    let zeros = expand(TypeSpec::Float, vec![floats(&[0.0])], vec![floats(&[-0.0, 1.5, 0.0])], false);
    assert!(duplicate(zeros.unwrap_err()));
    let nan = expand(TypeSpec::Float, vec![floats(&[f64::NAN])], vec![floats(&[1.0])], false);
    assert!(nan.unwrap_err().to_string().contains("must be non-null and finite"));
    Ok(())
}

#[test]
fn a_source_checks_its_keys_over_all_frames() {
    let mut op = branch::numbers::compute(ComputeShape::Expand1ToN);
    op.inputs.clear();
    let OpKind::Compute { call, shape, .. } = &mut op.kind else { panic!() };
    *shape = ComputeShape::Source;
    call.scope = InvocationScope::Once;
    call.args.clear();
    call.key = vec!["value".into()];
    let job = Job::new(op, WorkKind::Source, vec![AssignedUnit { unit: UnitRef::Global, rows: None }]);
    for (last, accepted) in [(3, true), (1, false)] {
        let mut worker = Frames(vec![(None, ints(&[1, 2])), (None, ints(&[last]))]);
        let result = ready(execute(job.task(), &Input::default(), &mut worker, &mut Children::default()));
        assert_eq!(result.is_ok(), accepted, "{result:?}");
    }
}
