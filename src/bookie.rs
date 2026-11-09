//! Single-bookie calls. A gRPC stub implements this; [`crate::MemoryBookie`] is the in-process stand-in.

use crate::error::Result;
use crate::types::{Entry, EntryId, LedgerId};

/// One open-ledger bookie.
///
/// `add_entry` / `recovery_add_entry` succeed only after that replica's journal is durable.
/// Entry ids on one bookie may have gaps. The same payload is idempotent; a different payload conflicts.
pub trait Bookie: Send + Sync {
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
