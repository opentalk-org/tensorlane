//! `tl` as a person starts it, on a project of this machine and on one of a real server over HTTP.
mod archive;
mod hidden;
#[allow(dead_code, reason = "the tests of the server use the rest")]
#[path = "../../../tl-server/tests/server/host.rs"]
mod host;
mod hosted;
mod local;
mod locks;
#[path = "../../../tl-server/tests/server/memory.rs"]
mod memory;
mod project;
mod remote;
mod repo;
#[allow(dead_code, reason = "the tests of the engine use the rest")]
#[path = "../../../../engine/tl-engine/tests/support/rig.rs"]
mod rig;
mod runs;
mod screens;
#[allow(dead_code, reason = "the tests of the server use the rest")]
#[path = "../../../tl-server/tests/server/shelf.rs"]
mod shelf;
mod source;
#[allow(dead_code, reason = "the tests of the server use the rest")]
#[path = "../../../tl-server/tests/server/spy.rs"]
mod spy;
mod tl;
#[allow(dead_code, reason = "the tests of the engine use the rest")]
#[path = "../../../../engine/tl-engine/tests/support/worker.rs"]
mod worker;
