//! Pipelined ledger writer with pending-add / ensemble-change reconciliation (BK #4924).
//!
//! Prefer [`PipelineWriter`] so one client can fill bookie journal batches: [`PipelineWriter::submit`]
//! starts the write-set append in the background; [`PipelineWriter::confirm`] joins Qa.

use std::collections::{BTreeSet, HashMap};
use std::sync::mpsc::{self, Receiver};
use std::sync::Arc;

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

/// Pipelined single-writer handle (preferred for throughput).
///
/// [`Self::submit`] records the entry as pending and starts the write-set append on a
/// background thread; [`Self::confirm`] joins Qa then advances LAC contiguously.
/// Ensemble change is blocked while any add is pending (BK #4194 / #4924).
pub struct PipelineWriter<'a> {
    metas: &'a dyn LedgerMetaStore,
    bookies: Arc<HashMap<BookieId, Arc<dyn Bookie>>>,
    meta: LedgerMeta,
    next: EntryId,
    lac: i64,
    pending: BTreeSet<EntryId>,
    completed: BTreeSet<EntryId>,
    inflight: HashMap<EntryId, Receiver<Result<usize>>>,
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

    /// Assign an entry id, mark it pending, and start the write-set append in the background.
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
        let (tx, rx) = mpsc::channel();
        self.inflight.insert(entry_id, rx);
        std::thread::spawn(move || {
            let refs = bookie_refs(&bookies);
            let res = append_entry(&refs, &meta, entry_id, lac, &payload);
            let _ = tx.send(res);
        });
        Ok(entry_id)
    }

    /// Wait for a submitted entry's Qa, then advance LAC contiguously.
    pub fn confirm(&mut self, entry_id: EntryId) -> Result<i64> {
        if !self.pending.contains(&entry_id) {
            return Err(Error::InvalidArgument(format!(
                "entry {entry_id} is not pending"
            )));
        }
        let rx = self.inflight.remove(&entry_id).ok_or_else(|| {
            Error::InvalidArgument(format!("entry {entry_id} has no in-flight append"))
        })?;
        let res = rx.recv().unwrap_or_else(|_| {
            Err(Error::Internal(
                "pipeline append worker dropped result".into(),
            ))
        });
        if let Err(err) = res {
            self.pending.remove(&entry_id);
            return Err(err);
        }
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
        if let Some(rx) = self.inflight.remove(&entry_id) {
            let _ = rx.recv();
        }
        Ok(())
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
}
