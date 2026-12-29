//! How alternative ports take turns. A routed union sends each row to one of its ports, and rows in another order
//! are another result.
use tl_core::{Hash, Map, Result, digest, invalid};
use tl_graph::PortId;
use tl_types::RouteRun;

use super::collect::Port;
use super::counts::Counts;

/// Ports, by their place, with the number of rows that each gets before the next one has its turn.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Routes(Vec<(usize, u64)>);

impl Routes {
    /// The turns that a receipt lists for each of its ports.
    pub fn of(ports: &[&[RouteRun]]) -> Result<Self> {
        let runs = ports.iter().enumerate().flat_map(|(port, runs)| runs.iter().map(move |run| (run, port)));
        let mut runs: Vec<_> = runs.collect();
        runs.sort_unstable_by_key(|(run, _)| run.start);
        let (mut routes, mut end) = (Self::default(), 0);
        for (run, port) in runs {
            if run.start != end {
                return Err(invalid("a receipt leaves out rows of a union"));
            }
            end += run.len;
            routes.push(port, run.len);
        }
        Ok(routes)
    }

    fn push(&mut self, port: usize, rows: u64) {
        match self.0.last_mut() {
            _ if rows == 0 => {}
            Some((last, known)) if *last == port => *known += rows,
            _ => self.0.push((port, rows)),
        }
    }

    pub fn turns(&self) -> Turns<'_> {
        Turns { left: &self.0, used: 0 }
    }

    /// As one column of numbers.
    pub fn numbers(&self) -> Vec<i64> {
        self.0.iter().flat_map(|(port, rows)| [*port as i64, *rows as i64]).collect()
    }

    pub fn from_numbers(numbers: &[i64]) -> Self {
        Self(numbers.as_chunks().0.iter().map(|[port, rows]| (*port as usize, rows.unsigned_abs())).collect())
    }

    /// Version of the order, together with the calls that the rows belong to.
    pub fn version(&self, ports: &Map<PortId, Port>) -> Hash {
        let counts = ports.iter().flat_map(|(port, table)| {
            let counts = table.counts.iter().flat_map(Counts::values).map(|rows| rows.to_string());
            std::iter::once(port.clone()).chain(counts).chain([table.written.root.rows.to_string()])
        });
        digest("routes-v2", counts.chain(self.numbers().iter().map(i64::to_string)))
    }
}

/// What is left of the turns of one result.
pub(crate) struct Turns<'a> {
    left: &'a [(usize, u64)],
    /// Rows of the first turn that are gone.
    used: u64,
}

impl Turns<'_> {
    /// Pass on the turns of the next calls, which have this many rows on each port, or leave them out.
    pub fn take(&mut self, mut rows: Vec<u64>, mut out: Option<&mut Routes>) -> Result<()> {
        while rows.iter().any(|rows| *rows > 0) {
            let other = || invalid("the rows of a union belong to other calls than recorded");
            let (&(port, len), rest) = self.left.split_first().ok_or_else(other)?;
            let wanted = rows.get_mut(port).filter(|rows| **rows > 0).ok_or_else(other)?;
            let taken = (*wanted).min(len - self.used);
            *wanted -= taken;
            self.used += taken;
            if self.used == len {
                (self.left, self.used) = (rest, 0);
            }
            if let Some(out) = &mut out {
                out.push(port, taken);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn calls_keep_the_order_of_their_rows() {
        let run = |start, len| RouteRun { start, len };
        // The first call returns A, B, A and the second one A, A, B.
        let routes = Routes::of(&[&[run(0, 1), run(2, 3)], &[run(1, 1), run(5, 1)]]).unwrap();
        assert_eq!(routes, Routes(vec![(0, 1), (1, 1), (0, 3), (1, 1)]));
        assert_eq!(Routes::from_numbers(&routes.numbers()), routes);
        let take = |calls: &[bool]| {
            let (mut turns, mut out) = (routes.turns(), Routes::default());
            for &kept in calls {
                turns.take(vec![2, 1], kept.then_some(&mut out)).unwrap();
            }
            out
        };
        assert_eq!(take(&[true, false]), Routes(vec![(0, 1), (1, 1), (0, 1)]));
        assert_eq!(take(&[false, true]), Routes(vec![(0, 2), (1, 1)]));
        assert_eq!(take(&[true, true]), routes);
        assert!(routes.turns().take(vec![0, 1], None).is_err());
        assert!(Routes::of(&[&[run(1, 1)]]).is_err());
    }
}
