//! The server end to end: `tl-client` over HTTP and HTTPS, and a real `LocalEngine` with a real store behind it.
mod access;
mod actors;
mod app;
mod assets;
mod catalog;
mod client;
mod files;
mod host;
mod join;
mod least;
mod memory;
mod neighbours;
mod overview;
mod project;
mod proxy;
mod removal;
#[allow(dead_code, reason = "the tests of the engine use the rest")]
#[path = "../../../../engine/tl-engine/tests/support/rig.rs"]
mod rig;
mod runs;
mod scopes;
mod screen;
mod secrets;
mod shelf;
mod spy;
mod watch;
mod workbench;
#[allow(dead_code, reason = "the tests of the engine use the rest")]
#[path = "../../../../engine/tl-engine/tests/support/worker.rs"]
mod worker;
