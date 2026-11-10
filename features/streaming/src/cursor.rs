//! Read positions of streaming calls (design §3.5, §5): what a call read, recorded with
//! every yield (`_cursor`) and with the call (`fg.calls.cursor`), and the rule that decides
//! whether the next run is a hit, a continuation, a rewind or a new call.

use serde::{Deserialize, Serialize};

/// Where a call stood in one stream parameter when it yielded: in pass `pass`, it had
/// consumed `offset` rows.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Position {
    pub param: String,
    pub pass: u64,
    pub offset: u64,
}

/// One pass over a stream parameter.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PassRead {
    /// Lance version the pass read (for a live first pass: the version when the call ended).
    pub version: u64,
    /// Rows consumed.
    pub rows: u64,
    /// The pass reached the end of its input.
    pub complete: bool,
    pub order: ReadOrder,
}

/// The order a pass read its rows in.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReadOrder {
    /// `_pos` order: its offsets name the same rows in the version it read.
    #[default]
    Table,
    /// The order rows of a `UNION ALL` of live inputs arrived in: its offsets name rows of
    /// that read only.
    Arrival,
}

impl ReadOrder {
    fn is_table(&self) -> bool {
        *self == ReadOrder::Table
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamRead {
    pub param: String,
    pub table: String,
    pub passes: Vec<PassRead>,
}

/// The final read positions of a call (`fg.calls.cursor`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallCursor {
    pub streams: Vec<StreamRead>,
    /// Rows skipped after failing `retries` times, by `_id`.
    #[serde(default)]
    pub skipped: Vec<String>,
}

/// One entry of the stored cursor: the `_cursor` struct of design §8 (`param`, `table`,
/// `version`, `pass`, `offset`), one per pass, plus whether the pass reached its end and the
/// rows skipped in that parameter.
#[derive(Serialize, Deserialize)]
struct Entry {
    param: String,
    table: String,
    version: u64,
    pass: u64,
    offset: u64,
    complete: bool,
    #[serde(default, skip_serializing_if = "ReadOrder::is_table")]
    order: ReadOrder,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    skipped: Vec<String>,
}

impl CallCursor {
    /// The stored form (`fg.calls.cursor`): a JSON list of `_cursor` entries.
    pub fn to_json(&self) -> String {
        let mut entries = Vec::new();
        for (i, s) in self.streams.iter().enumerate() {
            for (k, p) in s.passes.iter().enumerate() {
                entries.push(Entry {
                    param: s.param.clone(),
                    table: s.table.clone(),
                    version: p.version,
                    pass: k as u64,
                    offset: p.rows,
                    complete: p.complete,
                    order: p.order,
                    skipped: if i == 0 && k == 0 {
                        self.skipped.clone()
                    } else {
                        Vec::new()
                    },
                });
            }
        }
        serde_json::to_string(&entries).unwrap_or_default()
    }

    pub fn from_json(s: &str) -> Option<CallCursor> {
        let entries: Vec<Entry> = serde_json::from_str(s).ok()?;
        let mut out = CallCursor::default();
        for e in entries {
            out.skipped.extend(e.skipped);
            let read = match out.streams.iter_mut().find(|r| r.param == e.param) {
                Some(r) => r,
                None => {
                    out.streams.push(StreamRead {
                        param: e.param.clone(),
                        table: e.table.clone(),
                        passes: Vec::new(),
                    });
                    out.streams.last_mut().unwrap()
                }
            };
            read.passes.push(PassRead {
                version: e.version,
                rows: e.offset,
                complete: e.complete,
                order: e.order,
            });
        }
        Some(out)
    }

    /// A call that read each stream once to its end can continue over new rows (with
    /// `resume=`); one that made several passes or stopped early is redone as a new call.
    pub fn read_each_stream_once(&self) -> bool {
        self.streams
            .iter()
            .all(|s| s.passes.len() == 1 && s.passes[0].complete)
    }
}

/// A yield of an earlier call: its index in the output table and where the call stood.
#[derive(Clone, Debug)]
pub struct YieldPoint {
    pub index: u64,
    pub is_resume_type: bool,
    pub positions: Vec<Position>,
}

/// The yield to resume from: the last one of the `resume=` type whose positions are all
/// before `limits` (param → first offset that must be re-read). `None` = start over.
pub fn resume_point<'a>(
    yields: &'a [YieldPoint],
    limits: &[(String, u64)],
) -> Option<&'a YieldPoint> {
    yields
        .iter()
        .filter(|y| y.is_resume_type)
        .filter(|y| {
            limits.iter().all(|(param, limit)| {
                y.positions
                    .iter()
                    .filter(|p| &p.param == param)
                    .all(|p| p.pass == 0 && p.offset <= *limit)
            })
        })
        .max_by_key(|y| y.index)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn y(index: u64, resume: bool, offset: u64) -> YieldPoint {
        YieldPoint {
            index,
            is_resume_type: resume,
            positions: vec![Position {
                param: "rows".into(),
                pass: 0,
                offset,
            }],
        }
    }

    #[test]
    fn rewinds_to_the_last_state_before_the_changed_row() {
        let ys = vec![
            y(0, true, 10),
            y(1, false, 15),
            y(2, true, 20),
            y(3, true, 30),
        ];
        assert_eq!(resume_point(&ys, &[("rows".into(), 25)]).unwrap().index, 2);
        assert_eq!(resume_point(&ys, &[("rows".into(), 20)]).unwrap().index, 2);
        assert!(resume_point(&ys, &[("rows".into(), 5)]).is_none());
        assert_eq!(resume_point(&ys, &[]).unwrap().index, 3);
    }

    #[test]
    fn only_single_complete_passes_continue() {
        let mut c = CallCursor {
            streams: vec![StreamRead {
                param: "rows".into(),
                table: "t".into(),
                passes: vec![PassRead {
                    version: 3,
                    rows: 10,
                    complete: true,
                    order: ReadOrder::Table,
                }],
            }],
            skipped: vec!["r1".into()],
        };
        assert_eq!(CallCursor::from_json(&c.to_json()).unwrap(), c);
        assert!(!c.to_json().contains("order"));
        c.streams[0].passes[0].order = ReadOrder::Arrival;
        assert_eq!(CallCursor::from_json(&c.to_json()).unwrap(), c);
        c.streams[0].passes[0].order = ReadOrder::Table;
        assert!(c.read_each_stream_once());
        let again = c.streams[0].passes[0].clone();
        c.streams[0].passes.push(again);
        assert!(!c.read_each_stream_once());
    }
}
