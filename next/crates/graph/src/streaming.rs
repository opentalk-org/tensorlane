//! Streaming calls (design §3.5, §3.10, §5): the live log a call's first pass reads, the read
//! positions recorded with yields and calls, and the resume rule (hit, continue, rewind, new
//! call). The stages that run calls live in `fg-node`.

mod cursor;
mod live;
mod resume;

pub use cursor::{CallCursor, PassRead, Position, ReadOrder, StreamRead, YieldRead, resume_point};
pub use live::{Changed, LiveLog};
pub use resume::{PrevCall, Resume, RewindPoint, resume_rule};
