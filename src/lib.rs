//! BookKeeper-style client for [open-ledger](https://github.com/devotionalist/open-ledger) bookies.
//!
//! The client chooses write quorums, waits for Qa journal acks, fences, and
//! recovers the tail. It does not store entries. Point [`Bookie`] at openledgerd
//! (in-process [`MemoryBookie`] until the RPC stub exists).

#![deny(missing_docs)]

mod bookie;
mod client;
mod distribution;
mod error;
mod memory;
mod meta;
mod types;
mod writer;

pub use bookie::Bookie;
pub use client::{
    advance_lac, append_entry, change_ensemble, close_ledger, create_ledger_on_ensemble,
    create_open_ledger, read_entry, recover_ledger, LedgerWriter,
};
pub use distribution::{fragment_for, write_quorum_covered, write_set};
pub use error::{Error, Result};
pub use memory::MemoryBookie;
pub use meta::{LedgerMeta, LedgerMetaStore, MemoryMetaStore};
pub use types::{BookieId, Ensemble, Entry, EntryId, Fragment, LedgerId, MetaState, Quorum};
pub use writer::PipelineWriter;
