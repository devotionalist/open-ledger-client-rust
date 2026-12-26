//! BookKeeper-style client for [open-ledger](https://github.com/devotionalist/open-ledger) bookies.
//!
//! The client chooses write quorums, waits for Qa journal acks, fences, and
//! recovers the tail. It does not store entries. Point [`GrpcBookie`] at
//! openledgerd, or use [`MemoryBookie`] for in-process tests.

#![deny(missing_docs)]

mod blocking_pool;
mod bookie;
mod bookie_async;
mod client;
mod distribution;
mod error;
mod grpc_bookie;
mod memory;
mod meta;
mod registry;
mod types;
mod writer;

pub use bookie::Bookie;
pub use bookie_async::{
    AsyncFromSync, BoolDone, BookieAsync, Done, EntriesDone, EntryDone, IDsDone, Int64Done,
    SyncBookie,
};
pub use client::{
    advance_lac, append_entry, append_entry_async, append_entry_bytes, bookie_refs, change_ensemble, close_ledger,
    create_ledger_on_ensemble, create_open_ledger, default_qw_tail, read_entry, read_entry_async,
    read_entries_async, recover_ledger,
    ENV_QW_TAIL, LedgerWriter,
};
pub use distribution::{fragment_for, write_quorum_covered, write_set};
pub use error::{Error, ErrorKind, Result};
pub use grpc_bookie::{dial_bookie, dial_bookie_with_options, DialOptions, GrpcBookie};
pub use memory::MemoryBookie;
pub use meta::{LedgerMeta, LedgerMetaStore, MemoryMetaStore};
pub use registry::{
    parse_bookie_info_json, BookieInfo as RegistryBookieInfo, BookieRegistry, MemoryBookieRegistry,
};
pub use types::{BookieId, Ensemble, Entry, EntryId, Fragment, LedgerId, MetaState, Quorum};
pub use blocking_pool::{
    cpu_count, default_pipe_workers, default_rpc_workers, max_os_workers, schedule_pipe_job,
    schedule_rpc_job, ENV_PIPE_WORKERS, ENV_RPC_WORKERS,
};
pub use writer::PipelineWriter;

/// Bookie registry wire types and key constants.
pub mod bookie_registry {
    pub use crate::registry::{fields, keys, state, BookieInfo, BookieRegistry, MemoryBookieRegistry};
}

/// Generated Bookie protobuf / gRPC types.
pub mod pb {
    pub use crate::grpc_bookie::pb::*;
}
