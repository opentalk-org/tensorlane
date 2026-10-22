//! Workers (design §3.8, §7): worker definitions placed on machines, their environments
//! (uv lockfiles built once per machine, `docker://` images), the deployment modes
//! `process`, `docker` and `k3s`, restarts of crashed workers, and `fg node`, the node
//! runtime that hosts them and routes batches to them.

#![recursion_limit = "256"]

mod bundle;
mod commit_log;
mod docker;
mod env;
mod http;
mod image;
mod kube;
mod launch;
mod node;
mod pool;

pub use bundle::unpack;
pub use env::{Env, build as build_env, cache_root, env_paths, python_version};
pub use launch::{
    BASE_IMAGE, Launch, Mode, cgroup_wrapper, docker_create, docker_image, k3s_coordinator,
    k3s_daemonset, k3s_pod,
};
pub use node::{NodeHost, NodeOptions};
