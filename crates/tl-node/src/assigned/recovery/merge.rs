//! The rows kept from a failed attempt and the new ones, in parent order.
//! They pass on as the new ones arrive, so their size is never a limit.
use arrow_array::RecordBatch;
use arrow_select::interleave::interleave_record_batch;
use tl_core::{Error, Result, runtime};

pub(super) struct Merge {
    /// A retry that leaves failed rows out has gaps and publishes nothing.
    gaps: bool,
    prior: Option<RecordBatch>,
    /// The parent rows that run again, in order.
    selected: Vec<u32>,
    /// How many parent rows, kept rows and new rows have passed.
    parent: usize,
    kept: usize,
    fresh: usize,
}

impl Merge {
    pub(super) fn new(prior: Option<RecordBatch>, selected: Vec<u32>, gaps: bool) -> Self {
        Self { gaps, prior, selected, parent: 0, kept: 0, fresh: 0 }
    }

    /// `batch` after the kept rows that come before its last row.
    pub(super) fn push(&mut self, batch: &RecordBatch) -> Result<Option<RecordBatch>> {
        if self.gaps {
            return Ok(None);
        }
        let Some(prior) = &self.prior else {
            self.fresh += batch.num_rows();
            return Ok(Some(batch.clone()));
        };
        let mut order = Vec::new();
        for row in 0..batch.num_rows() {
            let at = *self.selected.get(self.fresh).ok_or(Error::PlanStale)? as usize;
            while self.parent < at {
                order.push((0, self.kept));
                self.kept += 1;
                self.parent += 1;
            }
            order.push((1, row));
            self.fresh += 1;
            self.parent += 1;
        }
        if self.kept > prior.num_rows() {
            return Err(Error::PlanStale);
        }
        interleave_record_batch(&[prior, batch], &order).map(Some).map_err(runtime)
    }

    /// The kept rows after the last new one of `count` parent rows.
    pub(super) fn finish(self, count: usize) -> Result<Option<RecordBatch>> {
        let total = self.prior.as_ref().map_or(0, RecordBatch::num_rows);
        if self.gaps || self.fresh != self.selected.len() || total + self.fresh != count {
            return Err(Error::PlanStale);
        }
        Ok(self
            .prior
            .map(|prior| prior.slice(self.kept, total - self.kept))
            .filter(|rest| rest.num_rows() > 0))
    }
}

#[test]
fn kept_and_new_rows_pass_in_parent_order() {
    use arrow_array::{ArrayRef, Int64Array, cast::AsArray, types::Int64Type};
    let rows = |values: &[i64]| {
        let array: ArrayRef = std::sync::Arc::new(Int64Array::from(values.to_vec()));
        RecordBatch::try_from_iter([("x", array)]).unwrap()
    };
    let list = |batch: &RecordBatch| batch.column(0).as_primitive::<Int64Type>().values().to_vec();
    let mut merge = Merge::new(Some(rows(&[0, 1, 4, 6, 7])), vec![2, 3, 5], false);
    assert_eq!(list(&merge.push(&rows(&[2])).unwrap().unwrap()), [0, 1, 2]);
    assert_eq!(list(&merge.push(&rows(&[3, 5])).unwrap().unwrap()), [3, 4, 5]);
    assert_eq!(list(&merge.finish(8).unwrap().unwrap()), [6, 7]);

    let mut all = Merge::new(None, vec![0, 1], false);
    assert_eq!(list(&all.push(&rows(&[8, 9])).unwrap().unwrap()), [8, 9]);
    assert!(all.finish(2).unwrap().is_none());

    let short = Merge::new(Some(rows(&[0])), vec![1], false);
    assert!(short.finish(2).is_err(), "a row that never came");
    let mut long = Merge::new(Some(rows(&[0])), vec![1], false);
    assert!(long.push(&rows(&[1, 2])).is_err(), "more rows than were selected");

    // Row 0 failed before and was left out, so row 1 has no kept row before it.
    let mut partial = Merge::new(Some(rows(&[2])), vec![1], true);
    assert!(partial.push(&rows(&[1])).unwrap().is_none());
}
