//! Pipelined ledger writer with pending-add / ensemble-change reconciliation (BK #4924).
//!
//! Prefer [`PipelineWriter`] so one client can fill bookie journal batches: [`PipelineWriter::submit`]
//! schedules the write-set append on a **shared worker pool** (not one OS thread per entry);
//! [`PipelineWriter::confirm`] joins Qa.

use std::collections::{BTreeSet, HashMap};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex, OnceLock};

use crate::bookie::Bookie;
use crate::client::{
    advance_lac, append_entry, change_ensemble, close_ledger, create_ledger_on_ensemble,
    create_open_ledger,
};
use crate::error::{Error, Result};
use crate::meta::{LedgerMeta, LedgerMetaStore};
use crate::types::{BookieId, Ensemble, EntryId, LedgerId, MetaState, Quorum};

/// Borrowed view of an owned bookie map for sync quorum helpers.
pub fn bookie_refs(map: &HashMap<BookieId, Arc<dyn Bookie>>) -> HashMap<BookieId, &dyn Bookie> {
    map.iter()
        .map(|(id, bookie)| (id.clone(), bookie.as_ref() as &dyn Bookie))
        .collect()
}

type PipeJob = Box<dyn FnOnce() + Send + 'static>;

/// Process-wide worker pool for [`PipelineWriter::submit`].
///
/// Sized for remote gRPC waits (many in-flight adds block on bookie RTT): roughly
/// `max(64, 4×CPU)`, not one OS thread per entry.
fn pipe_pool() -> &'static Sender<PipeJob> {
    static POOL: OnceLock<Sender<PipeJob>> = OnceLock::new();
    POOL.get_or_init(|| {
        let (tx, rx) = mpsc::channel::<PipeJob>();
        let rx = Arc::new(Mutex::new(rx));
        let n = std::thread::available_parallelism()
            .map(|p| p.get().saturating_mul(4).max(64))
            .unwrap_or(64);
        for i in 0..n {
            let rx = Arc::clone(&rx);
            std::thread::Builder::new()
                .name(format!("ol-client-pipe-{i}"))
                .spawn(move || {
                    // Hold the recv mutex only while taking a job — never across
                    // `job()` (bookie gRPC), or the pool collapses to one worker.
                    loop {
                        let job = {
                            let guard = rx.lock().expect("pipe pool rx");
                            guard.recv()
                        };
                        match job {
                            Ok(job) => job(),
                            Err(_) => break,
                        }
                    }
                })
                .expect("spawn pipe pool worker");
        }
        tx
    })
}

/// Run `job` on the shared pipeline worker pool (same pool as [`PipelineWriter::submit`]).
///
/// Use this from async adapters that already own entry-id / LAC state and only need
/// the write-set append off the Tokio worker — without spawning one OS thread per entry.
///
/// Steps:
/// 1. Box `job` and send it on the process-wide pipe pool channel.
/// 2. A pool worker pops and runs it (blocking gRPC/bookie I/O is expected).
///
/// Returns `Internal` if the pool channel is closed.
pub fn schedule_pipe_job(job: impl FnOnce() + Send + 'static) -> Result<()> {
    pipe_pool()
        .send(Box::new(job))
        .map_err(|_| Error::Internal("pipeline worker pool closed".into()))
}

/// One-shot result cell filled by a pipe-pool job; join via [`PipeSlot::wait`].
struct PipeSlot<T> {
    value: Mutex<Option<T>>,
    cv: std::sync::Condvar,
}

impl<T> PipeSlot<T> {
    fn new() -> Self {
        Self {
            value: Mutex::new(None),
            cv: std::sync::Condvar::new(),
        }
    }

    fn set(&self, v: T) {
        *self.value.lock().expect("pipe slot") = Some(v);
        self.cv.notify_one();
    }

    fn wait(self: &Arc<Self>) -> T {
        let mut g = self.value.lock().expect("pipe slot");
        while g.is_none() {
            g = self.cv.wait(g).expect("pipe slot cv");
        }
        g.take().expect("pipe slot value")
    }
}

/// Pipelined single-writer handle (preferred for throughput).
///
/// [`Self::submit`] records the entry as pending and starts the write-set append on the
/// shared pool; [`Self::confirm`] joins Qa then advances LAC contiguously.
/// Ensemble change is blocked while any add is pending (BK #4194 / #4924).
pub struct PipelineWriter<'a> {
    metas: &'a dyn LedgerMetaStore,
    bookies: Arc<HashMap<BookieId, Arc<dyn Bookie>>>,
    meta: LedgerMeta,
    next: EntryId,
    lac: i64,
    pending: BTreeSet<EntryId>,
    completed: BTreeSet<EntryId>,
    /// Background Qa waits started by [`Self::submit`].
    inflight: HashMap<EntryId, Arc<PipeSlot<Result<usize>>>>,
}

impl<'a> PipelineWriter<'a> {
    /// Create metadata + bookie storage and return a writer at entry 0.
    pub fn create(
        metas: &'a dyn LedgerMetaStore,
        bookies: Arc<HashMap<BookieId, Arc<dyn Bookie>>>,
        ledger_id: LedgerId,
        quorum: Quorum,
        ensemble: Ensemble,
        master_key: &[u8],
    ) -> Result<Self> {
        let refs = bookie_refs(&bookies);
        let meta = create_open_ledger(metas, &refs, ledger_id, quorum, ensemble, master_key)?;
        Ok(Self {
            metas,
            bookies,
            meta,
            next: 0,
            lac: -1,
            pending: BTreeSet::new(),
            completed: BTreeSet::new(),
            inflight: HashMap::new(),
        })
    }

    /// Last observed metadata.
    pub fn meta(&self) -> &LedgerMeta {
        &self.meta
    }

    /// LastAddConfirmed released by this writer.
    pub fn lac(&self) -> i64 {
        self.lac
    }

    /// Next entry id that will be assigned.
    pub fn next_entry_id(&self) -> EntryId {
        self.next
    }

    /// Entry ids submitted but not yet confirmed.
    pub fn pending(&self) -> &BTreeSet<EntryId> {
        &self.pending
    }

    /// Synchronous append: submit + confirm.
    pub fn append(&mut self, payload: &[u8]) -> Result<EntryId> {
        let id = self.submit(payload)?;
        self.confirm(id)?;
        Ok(id)
    }

    /// Assign an entry id, mark it pending, and start the write-set append on the shared pool.
    pub fn submit(&mut self, payload: &[u8]) -> Result<EntryId> {
        if self.meta.state != MetaState::Open {
            return Err(Error::InvalidArgument(
                "append requires ledger metadata OPEN".into(),
            ));
        }
        let entry_id = self.next;
        self.pending.insert(entry_id);
        self.next = entry_id
            .checked_add(1)
            .ok_or_else(|| Error::InvalidArgument("entry id overflow".into()))?;

        let bookies = Arc::clone(&self.bookies);
        let meta = self.meta.clone();
        let lac = self.lac;
        let payload = payload.to_vec();
        let slot = Arc::new(PipeSlot::new());
        let slot_job = Arc::clone(&slot);
        pipe_pool()
            .send(Box::new(move || {
                let refs = bookie_refs(&bookies);
                slot_job.set(append_entry(&refs, &meta, entry_id, lac, &payload));
            }))
            .map_err(|_| Error::Internal("pipeline worker pool closed".into()))?;
        self.inflight.insert(entry_id, slot);
        Ok(entry_id)
    }

    /// Wait for a submitted entry's Qa, then advance LAC contiguously.
    pub fn confirm(&mut self, entry_id: EntryId) -> Result<i64> {
        if !self.pending.contains(&entry_id) {
            return Err(Error::InvalidArgument(format!(
                "entry {entry_id} is not pending"
            )));
        }
        self.join_inflight(entry_id)?;
        self.pending.remove(&entry_id);
        self.completed.insert(entry_id);
        self.lac = advance_lac(self.lac, &self.completed);
        self.completed.retain(|id| (*id as i64) > self.lac);
        Ok(self.lac)
    }

    /// Drop a pending entry after a failed or cancelled pipeline attempt.
    pub fn abandon(&mut self, entry_id: EntryId) -> Result<()> {
        if !self.pending.remove(&entry_id) {
            return Err(Error::InvalidArgument(format!(
                "entry {entry_id} is not pending"
            )));
        }
        if let Some(slot) = self.inflight.remove(&entry_id) {
            let _ = slot.wait();
        }
        Ok(())
    }

    fn join_inflight(&mut self, entry_id: EntryId) -> Result<()> {
        let slot = self.inflight.remove(&entry_id).ok_or_else(|| {
            Error::InvalidArgument(format!("entry {entry_id} has no in-flight append"))
        })?;
        match slot.wait() {
            Ok(_) => Ok(()),
            Err(err) => {
                self.pending.remove(&entry_id);
                Err(err)
            }
        }
    }

    /// Append a new fragment starting at the next unissued entry id.
    ///
    /// Refuses while any add is still pending (#4924).
    pub fn change_ensemble(&mut self, ensemble: Ensemble) -> Result<&LedgerMeta> {
        if !self.pending.is_empty() {
            return Err(Error::InvalidArgument(format!(
                "ensemble change blocked by {} pending add(s); drain or abandon first",
                self.pending.len()
            )));
        }
        let first = self.next;
        let meta = change_ensemble(self.metas, self.meta.ledger_id, first, ensemble)?;
        let newest = meta
            .fragments
            .last()
            .ok_or_else(|| Error::InvalidArgument("ledger has no fragments".into()))?;
        let refs = bookie_refs(&self.bookies);
        create_ledger_on_ensemble(
            &refs,
            &newest.ensemble,
            self.meta.ledger_id,
            &meta.master_key,
        )?;
        self.meta = meta;
        Ok(&self.meta)
    }

    /// Seal metadata at this writer's LAC. Pending must be empty.
    pub fn close(&mut self) -> Result<i64> {
        if !self.pending.is_empty() {
            return Err(Error::InvalidArgument(
                "close blocked by pending adds".into(),
            ));
        }
        let last = close_ledger(self.metas, self.meta.ledger_id, self.lac)?;
        self.meta = self.metas.get(self.meta.ledger_id)?;
        Ok(last)
    }
}

impl Drop for PipelineWriter<'_> {
    fn drop(&mut self) {
        let ids: Vec<_> = self.inflight.keys().copied().collect();
        for id in ids {
            let _ = self.abandon(id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::MemoryBookie;
    use crate::meta::MemoryMetaStore;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    const KEY: &[u8] = b"k";

    struct Cluster {
        bookies: Arc<HashMap<BookieId, Arc<dyn Bookie>>>,
        ids: Vec<BookieId>,
    }

    impl Cluster {
        fn new(n: usize) -> Self {
            let ids: Vec<_> = (0..n).map(|i| format!("b{i}")).collect();
            let bookies: HashMap<BookieId, Arc<dyn Bookie>> = ids
                .iter()
                .cloned()
                .map(|id| (id, Arc::new(MemoryBookie::new()) as Arc<dyn Bookie>))
                .collect();
            Self {
                bookies: Arc::new(bookies),
                ids,
            }
        }
    }

    #[test]
    fn ensemble_change_blocked_while_pending() {
        let cluster = Cluster::new(4);
        let metas = MemoryMetaStore::new();
        let first: Ensemble = cluster.ids[..3].to_vec();
        let mut w = PipelineWriter::create(
            &metas,
            Arc::clone(&cluster.bookies),
            1,
            Quorum {
                e: 3,
                qw: 3,
                qa: 2,
            },
            first,
            KEY,
        )
        .unwrap();
        let e0 = w.submit(b"a").unwrap();
        w.confirm(e0).unwrap();
        let _e1 = w.submit(b"b").unwrap();
        assert_eq!(w.pending().len(), 1);
        let next: Ensemble = cluster.ids[1..].to_vec();
        assert!(matches!(
            w.change_ensemble(next.clone()),
            Err(Error::InvalidArgument(_))
        ));
        w.confirm(1).unwrap();
        w.change_ensemble(next).unwrap();
        let e2 = w.append(b"c").unwrap();
        assert_eq!(e2, 2);
        assert!(cluster.bookies["b0"].read_entry(1, 2).is_err());
        assert_eq!(cluster.bookies["b3"].read_entry(1, 2).unwrap().payload, b"c");
    }

    #[test]
    fn confirm_out_of_order_does_not_skip_lac() {
        let cluster = Cluster::new(3);
        let metas = MemoryMetaStore::new();
        let mut w = PipelineWriter::create(
            &metas,
            Arc::clone(&cluster.bookies),
            1,
            Quorum {
                e: 3,
                qw: 3,
                qa: 2,
            },
            cluster.ids.clone(),
            KEY,
        )
        .unwrap();
        let a = w.submit(b"0").unwrap();
        let b = w.submit(b"1").unwrap();
        let c = w.submit(b"2").unwrap();
        w.confirm(c).unwrap();
        assert_eq!(w.lac(), -1);
        w.confirm(a).unwrap();
        assert_eq!(w.lac(), 0);
        w.confirm(b).unwrap();
        assert_eq!(w.lac(), 2);
    }

    /// Slow bookie in Qw=3 Qa=2: [`PipelineWriter::submit`] must return before the slow ack.
    #[test]
    fn submit_returns_before_slow_bookie_acks() {
        #[derive(Default)]
        struct GateBookie {
            inner: MemoryBookie,
            delay_ms: AtomicUsize,
        }

        impl Bookie for GateBookie {
            fn create_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
                self.inner.create_ledger(ledger_id, master_key)
            }
            fn add_entry(
                &self,
                ledger_id: LedgerId,
                entry_id: EntryId,
                lac: i64,
                payload: &[u8],
                master_key: &[u8],
            ) -> Result<()> {
                let d = self.delay_ms.load(Ordering::Relaxed);
                if d > 0 {
                    std::thread::sleep(Duration::from_millis(d as u64));
                }
                self.inner
                    .add_entry(ledger_id, entry_id, lac, payload, master_key)
            }
            fn recovery_add_entry(
                &self,
                ledger_id: LedgerId,
                entry_id: EntryId,
                lac: i64,
                payload: &[u8],
                master_key: &[u8],
            ) -> Result<()> {
                self.inner
                    .recovery_add_entry(ledger_id, entry_id, lac, payload, master_key)
            }
            fn read_entry(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<crate::types::Entry> {
                self.inner.read_entry(ledger_id, entry_id)
            }
            fn read_entries(
                &self,
                ledger_id: LedgerId,
                from_entry_id: EntryId,
                max: usize,
            ) -> Result<Vec<crate::types::Entry>> {
                self.inner.read_entries(ledger_id, from_entry_id, max)
            }
            fn list_entries(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>> {
                self.inner.list_entries(ledger_id)
            }
            fn fence_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
                self.inner.fence_ledger(ledger_id, master_key)
            }
            fn set_explicit_lac(&self, ledger_id: LedgerId, lac: i64, master_key: &[u8]) -> Result<()> {
                self.inner.set_explicit_lac(ledger_id, lac, master_key)
            }
            fn read_last_confirmed(&self, ledger_id: LedgerId) -> Result<i64> {
                self.inner.read_last_confirmed(ledger_id)
            }
            fn last_entry_id(&self, ledger_id: LedgerId) -> Result<i64> {
                self.inner.last_entry_id(ledger_id)
            }
            fn is_fenced(&self, ledger_id: LedgerId) -> Result<bool> {
                self.inner.is_fenced(ledger_id)
            }
            fn delete_ledger(&self, ledger_id: LedgerId) -> Result<()> {
                self.inner.delete_ledger(ledger_id)
            }
        }

        let slow = Arc::new(GateBookie {
            inner: MemoryBookie::new(),
            delay_ms: AtomicUsize::new(200),
        });
        let ids = vec!["b0".into(), "b1".into(), "b2".into()];
        let bookies: Arc<HashMap<BookieId, Arc<dyn Bookie>>> = Arc::new(HashMap::from([
            ("b0".into(), Arc::new(MemoryBookie::new()) as Arc<dyn Bookie>),
            ("b1".into(), Arc::new(MemoryBookie::new()) as Arc<dyn Bookie>),
            ("b2".into(), slow as Arc<dyn Bookie>),
        ]));
        let metas = MemoryMetaStore::new();
        let mut w = PipelineWriter::create(
            &metas,
            bookies,
            1,
            Quorum {
                e: 3,
                qw: 3,
                qa: 2,
            },
            ids,
            KEY,
        )
        .unwrap();
        let t0 = Instant::now();
        let id = w.submit(b"x").unwrap();
        assert!(
            t0.elapsed() < Duration::from_millis(80),
            "submit must not wait for the slow bookie: {:?}",
            t0.elapsed()
        );
        w.confirm(id).unwrap();
    }
}
