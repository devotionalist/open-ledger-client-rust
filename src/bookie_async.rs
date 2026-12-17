//! Callback-API surface for one bookie (Go `BookieAsync` equivalent).
//!
//! Callers schedule work and return immediately; completion arrives on the
//! callback. Do not perform further synchronous RPCs or sleep inside the callback.

use std::any::Any;
use std::sync::mpsc;

use crate::bookie::Bookie;
use crate::error::Result;
use crate::types::{Entry, EntryId, LedgerId};

/// Completion for RPCs that return only success/failure.
pub type Done = Box<dyn FnOnce(Result<()>) + Send>;

/// Completion for a single-entry read.
pub type EntryDone = Box<dyn FnOnce(Entry, Result<()>) + Send>;

/// Completion for a multi-entry read.
pub type EntriesDone = Box<dyn FnOnce(Vec<Entry>, Result<()>) + Send>;

/// Completion for a list of entry ids.
pub type IDsDone = Box<dyn FnOnce(Vec<EntryId>, Result<()>) + Send>;

/// Completion for an int64 result (LAC / last entry id).
pub type Int64Done = Box<dyn FnOnce(i64, Result<()>) + Send>;

/// Completion for a bool result.
pub type BoolDone = Box<dyn FnOnce(bool, Result<()>) + Send>;

/// Callback-API surface for one bookie.
pub trait BookieAsync: Send + Sync {
    /// Async create ledger.
    fn create_ledger_async(&self, ledger_id: LedgerId, master_key: &[u8], done: Done);
    /// Async normal add.
    fn add_entry_async(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: &[u8],
        master_key: &[u8],
        done: Done,
    );
    /// Async recovery add.
    fn recovery_add_entry_async(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: &[u8],
        master_key: &[u8],
        done: Done,
    );
    /// Async read one entry.
    fn read_entry_async(&self, ledger_id: LedgerId, entry_id: EntryId, done: EntryDone);
    /// Async range read.
    fn read_entries_async(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: usize,
        done: EntriesDone,
    );
    /// Async list entry ids.
    fn list_entries_async(&self, ledger_id: LedgerId, done: IDsDone);
    /// Async fence.
    fn fence_ledger_async(&self, ledger_id: LedgerId, master_key: &[u8], done: Done);
    /// Async set explicit LAC.
    fn set_explicit_lac_async(&self, ledger_id: LedgerId, lac: i64, master_key: &[u8], done: Done);
    /// Async read last confirmed.
    fn read_last_confirmed_async(&self, ledger_id: LedgerId, done: Int64Done);
    /// Async last entry id.
    fn last_entry_id_async(&self, ledger_id: LedgerId, done: Int64Done);
    /// Async is-fenced.
    fn is_fenced_async(&self, ledger_id: LedgerId, done: BoolDone);
    /// Async delete ledger.
    fn delete_ledger_async(&self, ledger_id: LedgerId, done: Done);
}

/// Adapts [`BookieAsync`] to the blocking [`Bookie`] interface.
pub struct SyncBookie<A: BookieAsync> {
    /// Inner async bookie.
    pub inner: A,
}

impl<A: BookieAsync> SyncBookie<A> {
    /// Wrap an async bookie as a blocking [`Bookie`].
    pub fn new(inner: A) -> Self {
        Self { inner }
    }

    fn wait(&self, run: impl FnOnce(Done)) -> Result<()> {
        let (tx, rx) = mpsc::channel();
        run(Box::new(move |res| {
            let _ = tx.send(res);
        }));
        rx.recv().unwrap_or_else(|_| {
            Err(crate::error::Error::Internal(
                "async bookie callback dropped".into(),
            ))
        })
    }
}

impl<A: BookieAsync + 'static> Bookie for SyncBookie<A> {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn create_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        self.wait(|done| self.inner.create_ledger_async(ledger_id, master_key, done))
    }

    fn add_entry(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: &[u8],
        master_key: &[u8],
    ) -> Result<()> {
        self.wait(|done| {
            self.inner
                .add_entry_async(ledger_id, entry_id, lac, payload, master_key, done)
        })
    }

    fn recovery_add_entry(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: &[u8],
        master_key: &[u8],
    ) -> Result<()> {
        self.wait(|done| {
            self.inner
                .recovery_add_entry_async(ledger_id, entry_id, lac, payload, master_key, done)
        })
    }

    fn read_entry(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
        let (tx, rx) = mpsc::channel();
        self.inner.read_entry_async(
            ledger_id,
            entry_id,
            Box::new(move |entry, res| {
                let _ = tx.send(res.map(|_| entry));
            }),
        );
        rx.recv().unwrap_or_else(|_| {
            Err(crate::error::Error::Internal(
                "async bookie callback dropped".into(),
            ))
        })
    }

    fn read_entries(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: usize,
    ) -> Result<Vec<Entry>> {
        let (tx, rx) = mpsc::channel();
        self.inner.read_entries_async(
            ledger_id,
            from_entry_id,
            max,
            Box::new(move |entries, res| {
                let _ = tx.send(res.map(|_| entries));
            }),
        );
        rx.recv().unwrap_or_else(|_| {
            Err(crate::error::Error::Internal(
                "async bookie callback dropped".into(),
            ))
        })
    }

    fn list_entries(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>> {
        let (tx, rx) = mpsc::channel();
        self.inner.list_entries_async(
            ledger_id,
            Box::new(move |ids, res| {
                let _ = tx.send(res.map(|_| ids));
            }),
        );
        rx.recv().unwrap_or_else(|_| {
            Err(crate::error::Error::Internal(
                "async bookie callback dropped".into(),
            ))
        })
    }

    fn fence_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        self.wait(|done| self.inner.fence_ledger_async(ledger_id, master_key, done))
    }

    fn set_explicit_lac(&self, ledger_id: LedgerId, lac: i64, master_key: &[u8]) -> Result<()> {
        self.wait(|done| {
            self.inner
                .set_explicit_lac_async(ledger_id, lac, master_key, done)
        })
    }

    fn read_last_confirmed(&self, ledger_id: LedgerId) -> Result<i64> {
        let (tx, rx) = mpsc::channel();
        self.inner.read_last_confirmed_async(
            ledger_id,
            Box::new(move |v, res| {
                let _ = tx.send(res.map(|_| v));
            }),
        );
        rx.recv().unwrap_or_else(|_| {
            Err(crate::error::Error::Internal(
                "async bookie callback dropped".into(),
            ))
        })
    }

    fn last_entry_id(&self, ledger_id: LedgerId) -> Result<i64> {
        let (tx, rx) = mpsc::channel();
        self.inner.last_entry_id_async(
            ledger_id,
            Box::new(move |v, res| {
                let _ = tx.send(res.map(|_| v));
            }),
        );
        rx.recv().unwrap_or_else(|_| {
            Err(crate::error::Error::Internal(
                "async bookie callback dropped".into(),
            ))
        })
    }

    fn is_fenced(&self, ledger_id: LedgerId) -> Result<bool> {
        let (tx, rx) = mpsc::channel();
        self.inner.is_fenced_async(
            ledger_id,
            Box::new(move |v, res| {
                let _ = tx.send(res.map(|_| v));
            }),
        );
        rx.recv().unwrap_or_else(|_| {
            Err(crate::error::Error::Internal(
                "async bookie callback dropped".into(),
            ))
        })
    }

    fn delete_ledger(&self, ledger_id: LedgerId) -> Result<()> {
        self.wait(|done| self.inner.delete_ledger_async(ledger_id, done))
    }
}

/// Wrap a sync [`Bookie`] as [`BookieAsync`] (schedules on the capped RPC OS bridge).
pub struct AsyncFromSync<B: Bookie + 'static> {
    inner: std::sync::Arc<B>,
}

impl<B: Bookie + 'static> AsyncFromSync<B> {
    /// Wrap `inner`.
    pub fn new(inner: B) -> Self {
        Self {
            inner: std::sync::Arc::new(inner),
        }
    }

    /// Wrap an existing [`Arc`].
    pub fn from_arc(inner: std::sync::Arc<B>) -> Self {
        Self { inner }
    }

    /// Run `work` on the process RPC bridge (≤ `2×CPU`); inline if the pool is closed.
    fn spawn_cb(work: impl FnOnce() + Send + 'static) {
        crate::blocking_pool::run_on_rpc_pool(work);
    }
}

impl<B: Bookie + 'static> BookieAsync for AsyncFromSync<B> {
    fn create_ledger_async(&self, ledger_id: LedgerId, master_key: &[u8], done: Done) {
        let b = std::sync::Arc::clone(&self.inner);
        let key = master_key.to_vec();
        Self::spawn_cb(move || done(b.create_ledger(ledger_id, &key)));
    }

    fn add_entry_async(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: &[u8],
        master_key: &[u8],
        done: Done,
    ) {
        let b = std::sync::Arc::clone(&self.inner);
        let payload = payload.to_vec();
        let key = master_key.to_vec();
        Self::spawn_cb(move || done(b.add_entry(ledger_id, entry_id, lac, &payload, &key)));
    }

    fn recovery_add_entry_async(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: &[u8],
        master_key: &[u8],
        done: Done,
    ) {
        let b = std::sync::Arc::clone(&self.inner);
        let payload = payload.to_vec();
        let key = master_key.to_vec();
        Self::spawn_cb(move || {
            done(b.recovery_add_entry(ledger_id, entry_id, lac, &payload, &key))
        });
    }

    fn read_entry_async(&self, ledger_id: LedgerId, entry_id: EntryId, done: EntryDone) {
        let b = std::sync::Arc::clone(&self.inner);
        Self::spawn_cb(move || match b.read_entry(ledger_id, entry_id) {
            Ok(e) => done(e, Ok(())),
            Err(err) => done(Entry::new(0, 0, -1, Vec::new()), Err(err)),
        });
    }

    fn read_entries_async(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: usize,
        done: EntriesDone,
    ) {
        let b = std::sync::Arc::clone(&self.inner);
        Self::spawn_cb(move || match b.read_entries(ledger_id, from_entry_id, max) {
            Ok(e) => done(e, Ok(())),
            Err(err) => done(Vec::new(), Err(err)),
        });
    }

    fn list_entries_async(&self, ledger_id: LedgerId, done: IDsDone) {
        let b = std::sync::Arc::clone(&self.inner);
        Self::spawn_cb(move || match b.list_entries(ledger_id) {
            Ok(ids) => done(ids, Ok(())),
            Err(err) => done(Vec::new(), Err(err)),
        });
    }

    fn fence_ledger_async(&self, ledger_id: LedgerId, master_key: &[u8], done: Done) {
        let b = std::sync::Arc::clone(&self.inner);
        let key = master_key.to_vec();
        Self::spawn_cb(move || done(b.fence_ledger(ledger_id, &key)));
    }

    fn set_explicit_lac_async(&self, ledger_id: LedgerId, lac: i64, master_key: &[u8], done: Done) {
        let b = std::sync::Arc::clone(&self.inner);
        let key = master_key.to_vec();
        Self::spawn_cb(move || done(b.set_explicit_lac(ledger_id, lac, &key)));
    }

    fn read_last_confirmed_async(&self, ledger_id: LedgerId, done: Int64Done) {
        let b = std::sync::Arc::clone(&self.inner);
        Self::spawn_cb(move || match b.read_last_confirmed(ledger_id) {
            Ok(v) => done(v, Ok(())),
            Err(err) => done(0, Err(err)),
        });
    }

    fn last_entry_id_async(&self, ledger_id: LedgerId, done: Int64Done) {
        let b = std::sync::Arc::clone(&self.inner);
        Self::spawn_cb(move || match b.last_entry_id(ledger_id) {
            Ok(v) => done(v, Ok(())),
            Err(err) => done(0, Err(err)),
        });
    }

    fn is_fenced_async(&self, ledger_id: LedgerId, done: BoolDone) {
        let b = std::sync::Arc::clone(&self.inner);
        Self::spawn_cb(move || match b.is_fenced(ledger_id) {
            Ok(v) => done(v, Ok(())),
            Err(err) => done(false, Err(err)),
        });
    }

    fn delete_ledger_async(&self, ledger_id: LedgerId, done: Done) {
        let b = std::sync::Arc::clone(&self.inner);
        Self::spawn_cb(move || done(b.delete_ledger(ledger_id)));
    }
}
