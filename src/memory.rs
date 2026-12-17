//! In-process bookie with the same add / fence / recovery-add rules as open-ledger.
//!
//! Not durable. Use it in tests and single-process embeds. Production points
//! [`crate::GrpcBookie`] at openledgerd.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Mutex;

use crate::bookie::Bookie;
use crate::error::{Error, Result};
use crate::types::{Entry, EntryId, LedgerId};

struct LedgerMem {
    master_key: Vec<u8>,
    fenced: bool,
    explicit_lac: i64,
    entries: BTreeMap<EntryId, Entry>,
}

/// Process-local bookie.
#[derive(Default)]
pub struct MemoryBookie {
    inner: Mutex<BTreeMap<LedgerId, LedgerMem>>,
}

impl MemoryBookie {
    /// Empty bookie.
    pub fn new() -> Self {
        Self::default()
    }

    fn with_mut<T>(
        &self,
        f: impl FnOnce(&mut BTreeMap<LedgerId, LedgerMem>) -> Result<T>,
    ) -> Result<T> {
        let mut guard = self.inner.lock().expect("memory bookie");
        f(&mut guard)
    }
}

impl Bookie for MemoryBookie {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn create_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        require_key(master_key)?;
        self.with_mut(|ledgers| match ledgers.get(&ledger_id) {
            None => {
                ledgers.insert(ledger_id, empty(master_key.to_vec(), false));
                Ok(())
            }
            Some(led) if led.master_key == master_key => Ok(()),
            Some(_) => Err(Error::Unauthorized(ledger_id)),
        })
    }

    fn add_entry(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: &[u8],
        master_key: &[u8],
    ) -> Result<()> {
        self.add(ledger_id, entry_id, lac, payload, master_key, false)
    }

    fn recovery_add_entry(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: &[u8],
        master_key: &[u8],
    ) -> Result<()> {
        self.add(ledger_id, entry_id, lac, payload, master_key, true)
    }

    fn read_entry(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
        self.with_mut(|ledgers| {
            let led = ledgers.get(&ledger_id).ok_or(Error::NotFound(ledger_id))?;
            led.entries
                .get(&entry_id)
                .cloned()
                .ok_or(Error::NoSuchEntry {
                    ledger_id,
                    entry_id,
                })
        })
    }

    fn read_entries(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: usize,
    ) -> Result<Vec<Entry>> {
        self.with_mut(|ledgers| {
            let led = ledgers.get(&ledger_id).ok_or(Error::NotFound(ledger_id))?;
            Ok(led
                .entries
                .range(from_entry_id..)
                .take(max)
                .map(|(_, entry)| entry.clone())
                .collect())
        })
    }

    fn list_entries(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>> {
        self.with_mut(|ledgers| {
            let led = ledgers.get(&ledger_id).ok_or(Error::NotFound(ledger_id))?;
            Ok(led.entries.keys().copied().collect())
        })
    }

    fn fence_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        require_key(master_key)?;
        self.with_mut(|ledgers| match ledgers.get_mut(&ledger_id) {
            None => {
                ledgers.insert(ledger_id, empty(master_key.to_vec(), true));
                Ok(())
            }
            Some(led) if led.master_key != master_key => Err(Error::Unauthorized(ledger_id)),
            Some(led) => {
                led.fenced = true;
                Ok(())
            }
        })
    }

    fn set_explicit_lac(&self, ledger_id: LedgerId, lac: i64, master_key: &[u8]) -> Result<()> {
        require_key(master_key)?;
        require_lac(lac)?;
        self.with_mut(|ledgers| {
            let led = ledgers
                .get_mut(&ledger_id)
                .ok_or(Error::NotFound(ledger_id))?;
            if led.master_key != master_key {
                return Err(Error::Unauthorized(ledger_id));
            }
            if led.fenced {
                return Err(Error::Fenced(ledger_id));
            }
            led.explicit_lac = lac;
            Ok(())
        })
    }

    fn read_last_confirmed(&self, ledger_id: LedgerId) -> Result<i64> {
        self.with_mut(|ledgers| {
            let led = ledgers.get(&ledger_id).ok_or(Error::NotFound(ledger_id))?;
            let piggy = led
                .entries
                .iter()
                .next_back()
                .map(|(_, entry)| entry.lac)
                .unwrap_or(-1);
            Ok(piggy.max(led.explicit_lac))
        })
    }

    fn last_entry_id(&self, ledger_id: LedgerId) -> Result<i64> {
        self.with_mut(|ledgers| {
            let led = ledgers.get(&ledger_id).ok_or(Error::NotFound(ledger_id))?;
            Ok(led
                .entries
                .iter()
                .next_back()
                .map(|(id, _)| *id as i64)
                .unwrap_or(-1))
        })
    }

    fn is_fenced(&self, ledger_id: LedgerId) -> Result<bool> {
        self.with_mut(|ledgers| {
            let led = ledgers.get(&ledger_id).ok_or(Error::NotFound(ledger_id))?;
            Ok(led.fenced)
        })
    }

    fn delete_ledger(&self, ledger_id: LedgerId) -> Result<()> {
        self.with_mut(|ledgers| {
            if ledgers.remove(&ledger_id).is_none() {
                Err(Error::NotFound(ledger_id))
            } else {
                Ok(())
            }
        })
    }
}

impl MemoryBookie {
    fn add(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: &[u8],
        master_key: &[u8],
        recovery: bool,
    ) -> Result<()> {
        require_key(master_key)?;
        require_lac(lac)?;
        self.with_mut(|ledgers| {
            let led = ledgers
                .get_mut(&ledger_id)
                .ok_or(Error::NotFound(ledger_id))?;
            if led.master_key != master_key {
                return Err(Error::Unauthorized(ledger_id));
            }
            if !recovery && led.fenced {
                return Err(Error::Fenced(ledger_id));
            }
            if let Some(existing) = led.entries.get(&entry_id) {
                if existing.payload.as_slice() != payload {
                    return Err(Error::Conflict {
                        ledger_id,
                        entry_id,
                    });
                }
                if existing.lac == lac {
                    return Ok(());
                }
            }
            led.entries.insert(
                entry_id,
                Entry::new(ledger_id, entry_id, lac, payload.to_vec()),
            );
            Ok(())
        })
    }
}

fn empty(master_key: Vec<u8>, fenced: bool) -> LedgerMem {
    LedgerMem {
        master_key,
        fenced,
        explicit_lac: -1,
        entries: BTreeMap::new(),
    }
}

fn require_key(key: &[u8]) -> Result<()> {
    if key.is_empty() {
        Err(Error::InvalidArgument(
            "master key must not be empty".into(),
        ))
    } else {
        Ok(())
    }
}

fn require_lac(lac: i64) -> Result<()> {
    if lac < -1 {
        Err(Error::InvalidArgument("lac must be >= -1".into()))
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &[u8] = b"k";

    #[test]
    fn gaps_fence_and_recovery_add() {
        let bookie = MemoryBookie::new();
        bookie.create_ledger(1, KEY).unwrap();
        bookie.add_entry(1, 0, -1, b"a", KEY).unwrap();
        bookie.add_entry(1, 2, 0, b"c", KEY).unwrap();
        assert!(matches!(
            bookie.read_entry(1, 1),
            Err(Error::NoSuchEntry { entry_id: 1, .. })
        ));
        assert_eq!(bookie.list_entries(1).unwrap(), vec![0, 2]);
        assert_eq!(bookie.read_last_confirmed(1).unwrap(), 0);

        bookie.set_explicit_lac(1, 2, KEY).unwrap();
        assert_eq!(bookie.read_last_confirmed(1).unwrap(), 2);
        bookie.fence_ledger(1, KEY).unwrap();
        assert!(matches!(
            bookie.add_entry(1, 3, 2, b"x", KEY),
            Err(Error::Fenced(1))
        ));
        bookie.recovery_add_entry(1, 4, 2, b"r", KEY).unwrap();
        assert_eq!(bookie.read_entry(1, 4).unwrap().payload, b"r");
    }

    #[test]
    fn fence_unknown_ledger_blocks_later_add() {
        let bookie = MemoryBookie::new();
        bookie.fence_ledger(9, KEY).unwrap();
        bookie.create_ledger(9, KEY).unwrap();
        assert!(bookie.is_fenced(9).unwrap());
        assert!(matches!(
            bookie.add_entry(9, 0, -1, b"a", KEY),
            Err(Error::Fenced(9))
        ));
    }
}
