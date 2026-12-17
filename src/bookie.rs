//! Single-bookie calls. [`crate::GrpcBookie`] talks to openledgerd; [`crate::MemoryBookie`] is in-process.

use std::any::Any;
use std::sync::Arc;

use crate::error::Result;
use crate::types::{Entry, EntryId, LedgerId};

/// One open-ledger bookie.
///
/// `add_entry` / `recovery_add_entry` succeed only after that replica's journal is durable.
/// Entry ids on one bookie may have gaps. The same payload is idempotent; a different payload conflicts.
/// Prefer [`crate::GrpcBookie::add_entry_await`] / [`crate::append_entry_async`] on hot paths; use this
/// blocking surface at process edges and in-process tests.
pub trait Bookie: Send + Sync {
    /// Downcast to a concrete bookie (e.g. [`crate::GrpcBookie`] for await RPCs).
    fn as_any(&self) -> &dyn Any;

    /// Create ledger storage. The same master key is idempotent and does not clear fence.
    fn create_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()>;

    /// Normal add. Fails when the ledger is fenced.
    fn add_entry(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: &[u8],
        master_key: &[u8],
    ) -> Result<()>;

    /// Recovery add. Allowed after fence.
    fn recovery_add_entry(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: &[u8],
        master_key: &[u8],
    ) -> Result<()>;

    /// Read one entry stored on this bookie.
    fn read_entry(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry>;

    /// This bookie's entries with `entry_id >= from_entry_id`, gaps skipped, at most `max`.
    fn read_entries(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: usize,
    ) -> Result<Vec<Entry>>;

    /// Entry ids stored here, ascending.
    fn list_entries(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>>;

    /// Persist fence. An unknown ledger is created already fenced.
    fn fence_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()>;

    /// Persist explicit LastAddConfirmed. Rejected once fenced.
    fn set_explicit_lac(&self, ledger_id: LedgerId, lac: i64, master_key: &[u8]) -> Result<()>;

    /// `max(explicit LAC, piggyback LAC of the highest stored entry)`, or `-1`.
    fn read_last_confirmed(&self, ledger_id: LedgerId) -> Result<i64>;

    /// Highest entry id stored here, or `-1`.
    fn last_entry_id(&self, ledger_id: LedgerId) -> Result<i64>;

    /// Whether this bookie has fenced the ledger.
    fn is_fenced(&self, ledger_id: LedgerId) -> Result<bool>;

    /// Drop this bookie's copy of the ledger.
    fn delete_ledger(&self, ledger_id: LedgerId) -> Result<()>;
}

impl<B: Bookie + ?Sized> Bookie for Arc<B> {
    fn as_any(&self) -> &dyn Any {
        (**self).as_any()
    }

    fn create_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        (**self).create_ledger(ledger_id, master_key)
    }

    fn add_entry(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: &[u8],
        master_key: &[u8],
    ) -> Result<()> {
        (**self).add_entry(ledger_id, entry_id, lac, payload, master_key)
    }

    fn recovery_add_entry(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: &[u8],
        master_key: &[u8],
    ) -> Result<()> {
        (**self).recovery_add_entry(ledger_id, entry_id, lac, payload, master_key)
    }

    fn read_entry(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
        (**self).read_entry(ledger_id, entry_id)
    }

    fn read_entries(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: usize,
    ) -> Result<Vec<Entry>> {
        (**self).read_entries(ledger_id, from_entry_id, max)
    }

    fn list_entries(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>> {
        (**self).list_entries(ledger_id)
    }

    fn fence_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        (**self).fence_ledger(ledger_id, master_key)
    }

    fn set_explicit_lac(&self, ledger_id: LedgerId, lac: i64, master_key: &[u8]) -> Result<()> {
        (**self).set_explicit_lac(ledger_id, lac, master_key)
    }

    fn read_last_confirmed(&self, ledger_id: LedgerId) -> Result<i64> {
        (**self).read_last_confirmed(ledger_id)
    }

    fn last_entry_id(&self, ledger_id: LedgerId) -> Result<i64> {
        (**self).last_entry_id(ledger_id)
    }

    fn is_fenced(&self, ledger_id: LedgerId) -> Result<bool> {
        (**self).is_fenced(ledger_id)
    }

    fn delete_ledger(&self, ledger_id: LedgerId) -> Result<()> {
        (**self).delete_ledger(ledger_id)
    }
}
