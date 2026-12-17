//! Fixed OS worker pools for blocking bookie I/O.
//!
//! Sync gRPC cannot run on the caller's Tokio workers, so hot-path work is
//! scheduled onto named pools. **Two pools are required**:
//!
//! - [`pipe_pool`] — entry-level orchestration (`append_entry` / [`crate::schedule_pipe_job`])
//! - [`rpc_pool`] — per-bookie AddEntry RPCs inside [`crate::client`] race helpers
//!
//! Nesting a wait on the same pool deadlocks when every worker is blocked in
//! `append_entry` waiting for child RPC jobs that cannot run.
//!
//! These workers are **RTT wait slots**, not CPU cores: each pipe job blocks until
//! Qa, so throughput ≈ `pipe_workers / mean_qa_latency`. Defaults:
//! `max(128, 4×CPU)` / `max(256, 8×CPU)`. Override with `OPENLEDGER_PIPE_WORKERS`
//! / `OPENLEDGER_RPC_WORKERS`.
//!
//! The queue is [`crossbeam_channel`] (cloned receivers) so workers do not serialize
//! on a shared `Mutex` around `recv` — that collapse showed up when scaling workers.

use std::sync::OnceLock;
use std::thread;

use crossbeam_channel::{unbounded, Sender};

type Job = Box<dyn FnOnce() + Send + 'static>;

/// Env: entry-orchestration worker count (default [`default_pipe_workers`]).
pub const ENV_PIPE_WORKERS: &str = "OPENLEDGER_PIPE_WORKERS";
/// Env: per-bookie RPC worker count (default [`default_rpc_workers`]).
pub const ENV_RPC_WORKERS: &str = "OPENLEDGER_RPC_WORKERS";

/// Default pipe workers: concurrent appends blocked on bookie Qa RTT.
pub fn default_pipe_workers() -> usize {
    thread::available_parallelism()
        .map(|p| p.get().saturating_mul(4).max(128))
        .unwrap_or(128)
}

/// Default RPC workers: write-set fanout while pipe workers wait on Qa.
pub fn default_rpc_workers() -> usize {
    thread::available_parallelism()
        .map(|p| p.get().saturating_mul(8).max(256))
        .unwrap_or(256)
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(default)
        .max(1)
}

fn spawn_pool(name_prefix: &str, workers: usize) -> Sender<Job> {
    let (tx, rx) = unbounded::<Job>();
    let n = workers.max(1);
    for i in 0..n {
        let rx = rx.clone();
        let name = format!("{name_prefix}-{i}");
        thread::Builder::new()
            .name(name)
            .spawn(move || {
                while let Ok(job) = rx.recv() {
                    job();
                }
            })
            .unwrap_or_else(|e| panic!("spawn {name_prefix} worker: {e}"));
    }
    tx
}

/// Process-wide pool for entry orchestration (pipe submit / `schedule_pipe_job`).
pub fn pipe_pool() -> &'static Sender<Job> {
    static POOL: OnceLock<Sender<Job>> = OnceLock::new();
    POOL.get_or_init(|| {
        let n = env_usize(ENV_PIPE_WORKERS, default_pipe_workers());
        spawn_pool("ol-pipe", n)
    })
}

/// Process-wide pool for per-bookie AddEntry (and similar) RPCs.
pub fn rpc_pool() -> &'static Sender<Job> {
    static POOL: OnceLock<Sender<Job>> = OnceLock::new();
    POOL.get_or_init(|| {
        let n = env_usize(ENV_RPC_WORKERS, default_rpc_workers());
        spawn_pool("ol-rpc", n)
    })
}

/// Run `job` on the shared pipe pool.
///
/// Steps:
/// 1. Box `job` and send it on the process-wide pipe pool channel.
/// 2. A pool worker pops and runs it (blocking gRPC/bookie I/O is expected).
///
/// Returns `false` if the pool channel is closed.
pub fn schedule_pipe_job(job: impl FnOnce() + Send + 'static) -> bool {
    pipe_pool().send(Box::new(job)).is_ok()
}

/// Run `job` on the shared RPC pool.
///
/// Returns `false` if the pool channel is closed.
pub fn schedule_rpc_job(job: impl FnOnce() + Send + 'static) -> bool {
    rpc_pool().send(Box::new(job)).is_ok()
}
