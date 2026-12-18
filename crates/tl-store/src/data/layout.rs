use super::Table;
use arrow_array::ArrayRef;
use arrow_schema::DataType;
use tl_core::{Error, Result};

impl Table {
    // All values of a block have one Arrow type. Count rows, including
    // nulls, so deleting the final inline or descriptor block is reversible.
    pub(super) fn count_inline(&mut self, columns: &[ArrayRef], rows: u64, remove: bool) -> Result<()> {
        for (i, (field, array)) in self.schema.iter().zip(columns).enumerate() {
            if !field.ty.contains_blob() {
                continue;
            }
            let mut ty = array.data_type();
            while let DataType::List(item) = ty {
                ty = item.data_type();
            }
            if *ty != DataType::Binary {
                continue;
            }
            let prior = self.inline_rows.get(&i).copied().unwrap_or_default();
            let next = if remove { prior.checked_sub(rows) } else { prior.checked_add(rows) }
                .ok_or(Error::PlanStale)?;
            if next == 0 {
                self.inline_rows.remove(&i);
            } else {
                self.inline_rows.insert(i, next);
            }
        }
        Ok(())
    }
}
