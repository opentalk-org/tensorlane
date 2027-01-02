//! What each command does with the project that it selected.
mod access;
mod actor;
pub(crate) mod app;
mod code;
mod data;
mod doctor;
mod editor;
mod history;
mod project;
mod run;
mod scratch;
mod services;
mod store;
mod transfer;

pub(crate) use access::{Secret, api, secret};
pub(crate) use actor::actor;
pub(crate) use code::code;
pub(crate) use data::{edit, schema, sql, watch};
pub(crate) use doctor::doctor;
pub(crate) use editor::editor;
pub(crate) use history::{branch, change_tag, diff, log, pin, reset, tag, unpin};
pub(crate) use project::ProjectCommand;
pub(crate) use run::{cancel, hand_over, hands_over, plan, retry, run, status, wait};
pub(crate) use scratch::scratch;
pub(crate) use services::{join, server, tune, workbench};
pub(crate) use store::{Store, gc, remove};
pub(crate) use transfer::{fetch, migrate, pull, push, revoke, share};
