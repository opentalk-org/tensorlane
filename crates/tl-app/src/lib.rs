//! Starts and stops the programs of `tl app run`. Each reaches its project
//! through the same API as everyone else, with a token of its own.
#![forbid(unsafe_code)]

mod local_run;
mod runner;

pub use local_run::{LocalAppLaunch, run_local_app};
