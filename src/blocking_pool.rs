//! Small OS bridge pools for **sync** bookie I/O only.
//!
//! Produce concurrency is Tokio tasks + [`crate::append_entry_async`] on the
//! caller runtime. These pools exist for:
//!
//! - [`crate::PipelineWriter`] / [`crate::schedule_pipe_job`] (sync tests, traffic bin)
//! - Sync [`crate::append_entry`] → per-bookie RPC jobs on the rpc bridge
//!
//! OS workers stay modest: default and hard cap are **`2×CPU`** (policy: dedicated
//! OS pools must not exceed twice the host parallelism). Override with
//! `OPENLEDGER_PIPE_WORKERS` / `OPENLEDGER_RPC_WORKERS` (still capped at `2×CPU`).
//! Nesting a wait on the **same** pool still deadlocks — pipe and rpc stay separate.
//!
//! The queue is [`crossbeam_channel`] (cloned receivers) so workers do not
//! serialize on a shared `Mutex` around `recv`.

use std::sync::OnceLock;
use std::thread;

use crossbeam_channel::{unbounded, Sender};

type Job = Box<dyn FnOnce() + Send + 'static>;

/// Env: sync entry-orchestration worker count (default [`default_pipe_workers`]).
pub const ENV_PIPE_WORKERS: &str = "OPENLEDGER_PIPE_WORKERS";
/// Env: sync per-bookie RPC worker count (default [`default_rpc_workers`]).
pub const ENV_RPC_WORKERS: &str = "OPENLEDGER_RPC_WORKERS";

/// Host parallelism (at least 1).
pub fn cpu_count() -> usize {
    thread::available_parallelism()
        .map(|p| p.get())
        .unwrap_or(1)
        .max(1)
}

/// Hard cap for dedicated OS bridge pools: `2×CPU`.
pub fn max_os_workers() -> usize {
    cpu_count().saturating_mul(2).max(2)
}

/// Default sync pipe bridge: `2×CPU` (capped by [`max_os_workers`]).
pub fn default_pipe_workers() -> usize {
    max_os_workers()
}

/// Default sync RPC bridge: `2×CPU` (capped by [`max_os_workers`]).
pub fn default_rpc_workers() -> usize {
    max_os_workers()
}

fn env_workers(name: &str, default: usize) -> usize {
    let cap = max_os_workers();
    let n = std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(default)
        .max(1);
    n.min(cap)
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

/// Process-wide pool for sync entry orchestration (`schedule_pipe_job`).
pub fn pipe_pool() -> &'static Sender<Job> {
    static POOL: OnceLock<Sender<Job>> = OnceLock::new();
    POOL.get_or_init(|| {
        let n = env_workers(ENV_PIPE_WORKERS, default_pipe_workers());
        spawn_pool("ol-pipe", n)
    })
}

/// Process-wide pool for sync per-bookie AddEntry (and similar) RPCs.
pub fn rpc_pool() -> &'static Sender<Job> {
    static POOL: OnceLock<Sender<Job>> = OnceLock::new();
    POOL.get_or_init(|| {
        let n = env_workers(ENV_RPC_WORKERS, default_rpc_workers());
        spawn_pool("ol-rpc", n)
    })
}

/// Run `job` on the shared sync pipe bridge.
///
/// Steps:
/// 1. Box `job` and send it on the process-wide pipe pool channel.
/// 2. A pool worker pops and runs it (blocking gRPC/bookie I/O is expected).
///
/// Returns `false` if the pool channel is closed.
pub fn schedule_pipe_job(job: impl FnOnce() + Send + 'static) -> bool {
    pipe_pool().send(Box::new(job)).is_ok()
}

/// Run `job` on the shared sync RPC bridge.
///
/// Returns `false` if the pool channel is closed.
pub fn schedule_rpc_job(job: impl FnOnce() + Send + 'static) -> bool {
    rpc_pool().send(Box::new(job)).is_ok()
}

/// Schedule `job` on the RPC bridge; if the pool is closed, run it inline.
pub fn run_on_rpc_pool(job: impl FnOnce() + Send + 'static) {
    if let Err(err) = rpc_pool().send(Box::new(job)) {
        (err.0)();
    }
}
