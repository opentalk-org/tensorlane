//! The resume rule (design §3.5, spec §4, 4.5): whether a streaming call is a hit, continues
//! from its last yield, rewinds to an earlier one, or starts as a new call. The rule is pure;
//! fg-node compares the inputs (`inputs_grew`, `changed_before`).

use fg_core::Key;
use fg_protocol::{CallStatus, YieldPoint};

use crate::streaming::cursor::{CallCursor, YieldRead, resume_point};

/// The resume rule's verdict. A rewind to the start is `Rewind{first yield}` (spec 4.5).
#[derive(Clone, Debug)]
pub enum Resume {
    Hit,
    Continue { from: YieldPoint },
    Rewind { to: YieldPoint },
    New,
}

/// The call a node may resume: its key, status, cursor, whether its op has `resume=`, and
/// its committed yields with their read positions in yield order (the last one is
/// `CallPlan.resume`'s point).
#[derive(Clone, Debug)]
pub struct PrevCall {
    pub call_key: Key,
    pub status: CallStatus,
    pub cursor: Option<CallCursor>,
    pub resume: bool,
    pub yields: Vec<RewindPoint>,
}

/// A committed yield as both the wire point and its cursor positions.
#[derive(Clone, Debug)]
pub struct RewindPoint {
    pub point: YieldPoint,
    pub read: YieldRead,
}

/// None → New. Any change (`changed_before` non-empty): `resume=` → Rewind to the last
/// resume-type yield before every changed offset when one exists; else New (never Hit).
/// Nothing changed and same key: Succeeded and nothing grew → Hit; `resume=`, single complete
/// pass per stream (`read_each_stream_once`) and a last resume-type yield → Continue from it;
/// else New.
/// `changed_before`: per stream parameter the first offset whose rows changed (empty =
/// nothing changed).
pub fn resume_rule(
    prev: Option<&PrevCall>,
    now_key: &Key,
    inputs_grew: bool,
    changed_before: &[(String, u64)],
) -> Resume {
    let Some(prev) = prev else {
        return Resume::New;
    };
    if !changed_before.is_empty() {
        if prev.resume
            && let Some(to) = rewind_point(prev, changed_before)
        {
            return Resume::Rewind { to };
        }
        return Resume::New;
    }
    if prev.call_key == *now_key {
        if prev.status == CallStatus::Succeeded && !inputs_grew {
            return Resume::Hit;
        }
        let single_pass = prev
            .cursor
            .as_ref()
            .is_none_or(CallCursor::read_each_stream_once);
        if prev.resume
            && single_pass
            && let Some(from) = last_point(prev)
        {
            return Resume::Continue { from };
        }
        return Resume::New;
    }
    Resume::New
}

/// The last committed yield of the `resume=` type, if any.
fn last_point(prev: &PrevCall) -> Option<YieldPoint> {
    prev.yields
        .iter()
        .filter(|y| y.read.is_resume_type)
        .max_by_key(|y| y.read.index)
        .map(|y| y.point.clone())
}

/// The point of the yield `resume_point` picks over the yields' read positions.
fn rewind_point(prev: &PrevCall, changed_before: &[(String, u64)]) -> Option<YieldPoint> {
    let reads: Vec<YieldRead> = prev.yields.iter().map(|y| y.read.clone()).collect();
    let chosen = resume_point(&reads, changed_before)?;
    prev.yields
        .iter()
        .find(|y| y.read.index == chosen.index)
        .map(|y| y.point.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::streaming::cursor::Position;

    fn point(i: u64, resume: bool, offset: u64) -> RewindPoint {
        RewindPoint {
            point: YieldPoint {
                call: "call-1".into(),
                bucket: 0,
                pos: i,
                yields_version: 1,
                fragment: None,
            },
            read: YieldRead {
                index: i,
                is_resume_type: resume,
                positions: vec![Position {
                    param: "rows".into(),
                    pass: 0,
                    offset,
                }],
            },
        }
    }

    fn prev(key: Key, status: CallStatus, resume: bool) -> PrevCall {
        PrevCall {
            call_key: key,
            status,
            cursor: None,
            resume,
            yields: vec![point(0, true, 10), point(1, true, 20)],
        }
    }

    #[test]
    fn the_rule_picks_hit_continue_rewind_or_new() {
        let k = Key::of(b"a");
        let other = Key::of(b"b");
        assert!(matches!(resume_rule(None, &k, false, &[]), Resume::New));
        let done = prev(k, CallStatus::Succeeded, true);
        assert!(matches!(
            resume_rule(Some(&done), &k, false, &[]),
            Resume::Hit
        ));
        match resume_rule(Some(&done), &k, true, &[]) {
            Resume::Continue { from } => assert_eq!(from.pos, 1),
            r => panic!("{r:?}"),
        }
        match resume_rule(Some(&done), &other, false, &[("rows".into(), 15)]) {
            Resume::Rewind { to } => assert_eq!(to.pos, 0),
            r => panic!("{r:?}"),
        }
        assert!(matches!(
            resume_rule(Some(&done), &other, false, &[("rows".into(), 5)]),
            Resume::New
        ));
        let plain = prev(k, CallStatus::Failed, false);
        assert!(matches!(
            resume_rule(Some(&plain), &k, false, &[]),
            Resume::New
        ));
    }

    #[test]
    fn last_point_picks_only_resume_type_yields() {
        let k = Key::of(b"a");
        let p = PrevCall {
            call_key: k,
            status: CallStatus::Succeeded,
            cursor: None,
            resume: true,
            yields: vec![point(0, true, 10), point(1, false, 20)],
        };
        match resume_rule(Some(&p), &k, true, &[]) {
            Resume::Continue { from } => assert_eq!(from.pos, 0),
            r => panic!("expected Continue from resume-type yield 0, got {r:?}"),
        }
        let no_ckpt = PrevCall {
            yields: vec![point(0, false, 10), point(1, false, 20)],
            ..p
        };
        assert!(matches!(
            resume_rule(Some(&no_ckpt), &k, true, &[]),
            Resume::New
        ));
    }

    #[test]
    fn multi_pass_or_incomplete_cursor_does_not_continue() {
        use crate::streaming::cursor::{PassRead, ReadOrder, StreamRead};
        let k = Key::of(b"a");
        let pass = |complete| PassRead {
            version: 1,
            rows: 10,
            complete,
            order: ReadOrder::Table,
        };
        let with_passes = |passes: Vec<PassRead>| PrevCall {
            call_key: k,
            status: CallStatus::Succeeded,
            cursor: Some(CallCursor {
                streams: vec![StreamRead {
                    param: "rows".into(),
                    table: "t".into(),
                    passes,
                }],
                skipped: Vec::new(),
            }),
            resume: true,
            yields: vec![point(0, true, 10)],
        };
        let single = with_passes(vec![pass(true)]);
        assert!(matches!(
            resume_rule(Some(&single), &k, true, &[]),
            Resume::Continue { .. }
        ));
        let multi = with_passes(vec![pass(true), pass(true)]);
        assert!(matches!(
            resume_rule(Some(&multi), &k, true, &[]),
            Resume::New
        ));
        let stopped_early = with_passes(vec![pass(false)]);
        assert!(matches!(
            resume_rule(Some(&stopped_early), &k, true, &[]),
            Resume::New
        ));
    }

    #[test]
    fn changed_before_never_returns_hit_even_with_matching_key() {
        let k = Key::of(b"a");
        let done = prev(k, CallStatus::Succeeded, true);
        match resume_rule(Some(&done), &k, false, &[("rows".into(), 15)]) {
            Resume::Rewind { to } => assert_eq!(to.pos, 0),
            r => panic!("expected Rewind, got {r:?}"),
        }
        assert!(matches!(
            resume_rule(Some(&done), &k, false, &[("rows".into(), 5)]),
            Resume::New
        ));
        let no_resume = prev(k, CallStatus::Succeeded, false);
        assert!(matches!(
            resume_rule(Some(&no_resume), &k, false, &[("rows".into(), 15)]),
            Resume::New
        ));
    }
}
