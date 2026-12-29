mod admission;
#[path = "../../tests/support/audio.rs"]
mod audio;
#[path = "../../tests/support/edits.rs"]
#[allow(dead_code)]
mod edits;
mod guards;
mod keep_occupied;
mod keys;
mod literal;
mod loop_keep;
mod loop_prefix;
mod loop_progress;
mod projection;
mod proofs;
mod retention;
#[path = "../../tests/support/mod.rs"]
mod support;
mod targets;
mod value;

#[path = "../../tests/support/sealed.rs"]
mod sealed;
