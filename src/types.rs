//! Ledger types shared with open-ledger bookies.

/// Globally unique ledger identifier.
pub type LedgerId = u64;

/// Entry id within a ledger. One bookie may store a non-contiguous subset.
pub type EntryId = u64;

/// Bookie identity.
pub type BookieId = String;

/// Ensemble membership for one fragment. Length equals [`Quorum::e`].
pub type Ensemble = Vec<BookieId>;

/// Ensemble size / write quorum / ack quorum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Quorum {
    /// Ensemble size.
    pub e: u32,
    /// Bookies that receive each entry.
    pub qw: u32,
    /// Journal acks required before the entry is confirmed.
    pub qa: u32,
}

impl Quorum {
    /// Single-replica quorum.
    pub const ONE: Self = Self { e: 1, qw: 1, qa: 1 };

    /// Validate `E >= Qw >= Qa >= 1`.
    pub fn validate(self) -> Result<(), &'static str> {
        if self.e == 0 || self.qw == 0 || self.qa == 0 {
            return Err("E/Qw/Qa must be >= 1");
        }
        if self.e < self.qw || self.qw < self.qa {
            return Err("require E >= Qw >= Qa");
        }
        Ok(())
    }
}

/// One fragment. Historical fragments are never rewritten.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fragment {
    /// First entry id covered by this fragment.
    pub first_entry_id: EntryId,
    /// Bookie ids.
    pub ensemble: Ensemble,
}

/// Authoritative ledger state. Lives in metadata, not on a bookie.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetaState {
    /// Accepting adds from the current writer.
    Open,
    /// Fencing and tail recovery in progress.
    InRecovery,
    /// Sealed. `last_entry_id` is final.
    Closed,
}

/// One ledger record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// Ledger id.
    pub ledger_id: LedgerId,
    /// Entry id.
    pub entry_id: EntryId,
    /// LastAddConfirmed piggybacked on this add.
    pub lac: i64,
    /// Opaque payload.
    pub payload: Vec<u8>,
}

impl Entry {
    /// Build an entry.
    pub fn new(
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: impl Into<Vec<u8>>,
    ) -> Self {
        Self {
            ledger_id,
            entry_id,
            lac,
            payload: payload.into(),
        }
    }
}
