//! Streaming calls (design §3.5, §3.10, §5): the live log a call's first pass reads, the read
//! positions recorded with yields and calls, and the resume rule (continue, rewind, new
//! call). The stages that run calls live in `fg-execution`; this crate holds the parts that
//! do not depend on a running job.

mod cursor;
mod live;

pub use cursor::{CallCursor, PassRead, Position, ReadOrder, StreamRead, YieldPoint, resume_point};

pub use live::LiveLog;
