//! The same checked symbol may also run on an unbatched group. Only the
//! invocation selects a vector width. Every index is local to that vector.
use super::{Call, Columns};
use std::io::{Error, Result};
use std::ops::Range;

fn budget() -> Error {
    Error::other("Rust vector output exceeds reorder budget")
}

// Charge spare slots as well as payloads. A truncated string or list can
// retain an allocation many times larger than its encoded value.
fn enqueue<T>(rows: &mut Vec<T>, child: T, heap: usize, remaining: &mut usize) -> Result<()> {
    *remaining = remaining.checked_sub(heap).ok_or_else(budget)?;
    if rows.len() == rows.capacity() {
        let old = rows.capacity();
        let growth = old.max(4).min(*remaining / size_of::<T>().max(1));
        if growth == 0 {
            return Err(budget());
        }
        rows.try_reserve_exact(growth).map_err(|_| budget())?;
        *remaining = remaining.checked_sub((rows.capacity() - old) * size_of::<T>()).ok_or_else(budget)?;
    }
    rows.push(child);
    Ok(())
}

impl Call<'_> {
    pub fn vectorized(&self) -> bool {
        self.layout.width.is_some()
    }

    pub fn require_vectorized(&self) -> Result<()> {
        if !self.vectorized() {
            return Err(Error::other("this output requires a vectorized call"));
        }
        Ok(())
    }

    pub(super) fn vectors(&self) -> impl Iterator<Item = Range<usize>> + use<> {
        let n = self.layout.scopes;
        let width = self.layout.width.unwrap_or(1);
        (0..n).step_by(width).map(move |i| i..n.min(i.saturating_add(width)))
    }

    pub fn lists<T>(
        &mut self,
        mut call: impl FnMut(Range<usize>) -> Result<Vec<T>>,
        mut emit: impl FnMut(&mut Self, usize, T) -> Result<()>,
    ) -> Result<()> {
        for parents in self.vectors() {
            let lists = call(parents.clone())?;
            if lists.len() != parents.len() {
                return Err(Error::other("expected exactly one result per input"));
            }
            for (index, list) in parents.zip(lists) {
                emit(self, index, list)?;
            }
        }
        Ok(())
    }

    pub fn children<T>(
        &mut self,
        index: usize,
        children: impl Iterator<Item = T>,
        size: impl Fn(&T) -> usize,
        pack: impl Fn(&mut [Columns], Vec<T>) -> Result<()>,
    ) -> Result<()> {
        self.emit(0..self.sent.len(), Some(index), children.map(Ok), &size, &pack)
    }

    pub fn indexed<T, I: IntoIterator<Item = (i64, T)>>(
        &mut self,
        call: impl FnMut(Range<usize>) -> Result<I>,
        size: impl Fn(&T) -> usize,
        pack: impl Fn(&mut [Columns], Vec<T>) -> Result<()>,
    ) -> Result<()> {
        self.reorder(call, &size, |caller, index, rows| {
            caller.emit(0..caller.sent.len(), Some(index), rows, &size, &pack)
        })
    }

    pub fn reorder<T, I: IntoIterator<Item = (i64, T)>>(
        &mut self,
        mut call: impl FnMut(Range<usize>) -> Result<I>,
        size: impl Fn(&T) -> usize,
        emit: impl Fn(&mut Self, usize, &mut dyn Iterator<Item = Result<T>>) -> Result<()>,
    ) -> Result<()> {
        for parents in self.vectors() {
            let values = call(parents.clone())?;
            let first = parents.start;
            // A later child of the first parent can follow that of any
            // sibling. Stream the first parent and bound the waiting suffix.
            let count = parents.len() - 1;
            let mut remaining =
                (64usize << 20).checked_sub(count.saturating_mul(size_of::<Vec<T>>())).ok_or_else(budget)?;
            let mut pending: Vec<Vec<T>> = (0..count).map(|_| Vec::new()).collect();
            let mut immediate = values.into_iter().filter_map(|(index, child)| {
                if index == 0 {
                    return Some(Ok(child));
                }
                let Some(rows) = usize::try_from(index).ok().and_then(|i| pending.get_mut(i - 1)) else {
                    return Some(Err(Error::other("invalid emitted parent index")));
                };
                let heap = size(&child);
                enqueue(rows, child, heap, &mut remaining).err().map(Err)
            });
            emit(self, first, &mut immediate)?;
            for (index, rows) in parents.skip(1).zip(pending) {
                emit(self, index, &mut rows.into_iter().map(Ok))?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Result, enqueue};
    use crate::Value;

    #[test]
    fn reorder_includes_reserved_space_at_every_level() {
        let text = String::with_capacity(257);
        let mut list = Vec::with_capacity(11);
        list.push(Some(text));
        list.push(None);
        assert_eq!(
            list.heap_bytes(),
            list.capacity() * size_of::<Option<String>>() + list[0].as_ref().unwrap().capacity()
        );
        let nested = vec![list];
        assert_eq!(
            nested.heap_bytes(),
            nested.capacity() * size_of::<Vec<Option<String>>>() + nested[0].heap_bytes()
        );
    }

    #[test]
    fn reorder_charges_only_new_allocations_and_rejects_growth_before_push() -> Result<()> {
        let mut pending = Vec::new();
        let mut remaining = 4 * size_of::<u64>();
        for n in 0..4u64 {
            enqueue(&mut pending, n, 0, &mut remaining)?;
            assert_eq!(remaining, 0);
        }
        assert!(enqueue(&mut pending, 4, 0, &mut remaining).is_err());
        assert_eq!(pending, [0, 1, 2, 3]);
        Ok(())
    }
}
