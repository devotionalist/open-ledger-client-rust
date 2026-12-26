//! Quorum append, fence coverage, and ledger recovery.
//!
//! These run in the broker. One bookie cannot seal the ledger tail.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::mpsc;
use std::sync::{Arc, OnceLock};
use std::thread;

use bytes::Bytes;
use tokio::sync::Semaphore;

use crate::blocking_pool;
use crate::bookie::Bookie;
use crate::distribution::{fragment_for, write_quorum_covered, write_set};
use crate::error::{Error, Result};
use crate::grpc_bookie::GrpcBookie;
use crate::meta::{validate_ensemble, LedgerMeta, LedgerMetaStore};
use crate::types::{BookieId, Ensemble, Entry, EntryId, LedgerId, MetaState, Quorum};

const CAS_ATTEMPTS: usize = 16;

/// Env override for max concurrent Qw fanouts still draining after Qa return.
pub const ENV_QW_TAIL: &str = "OPENLEDGER_QW_TAIL";

/// Default Qw-tail permit count: `max(128, 4×CPU)` (permits, not OS threads).
pub fn default_qw_tail() -> usize {
    thread::available_parallelism()
        .map(|p| p.get().saturating_mul(4).max(128))
        .unwrap_or(128)
}

/// Caps in-flight write-set fanouts whose Qw tails may outlive Qa return.
///
/// One permit per fanout: acquire before launching AddEntry; drop when the last
/// replica of that fanout finishes. Async and sync paths share this semaphore.
fn qw_tail_sem() -> Arc<Semaphore> {
    static SEM: OnceLock<Arc<Semaphore>> = OnceLock::new();
    Arc::clone(SEM.get_or_init(|| {
        let max = std::env::var(ENV_QW_TAIL)
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or_else(default_qw_tail)
            .max(1);
        Arc::new(Semaphore::new(max))
    }))
}

/// Borrowed `&dyn Bookie` view of an owned bookie map (for sync helpers that
/// still take `&dyn Bookie`).
pub fn bookie_refs(map: &HashMap<BookieId, Arc<dyn Bookie>>) -> HashMap<BookieId, &dyn Bookie> {
    map.iter()
        .map(|(id, bookie)| (id.clone(), bookie.as_ref() as &dyn Bookie))
        .collect()
}

/// AddEntry on one bookie: await tonic when [`GrpcBookie`], else `spawn_blocking`.
///
/// Steps:
/// 1. Downcast to [`GrpcBookie`] via [`Bookie::as_any`].
/// 2. If grpc → [`GrpcBookie::add_entry_await`] on the caller runtime (true async I/O).
/// 3. Else (e.g. [`crate::MemoryBookie`]) run [`Bookie::add_entry`] on the blocking
///    pool so a slow sync replica cannot stall the Tokio worker (or current-thread tests).
async fn add_entry_on_bookie(
    bookie: Arc<dyn Bookie>,
    ledger_id: LedgerId,
    entry_id: EntryId,
    lac: i64,
    payload: Bytes,
    master_key: Bytes,
) -> Result<()> {
    if let Some(g) = bookie.as_any().downcast_ref::<GrpcBookie>() {
        let g = g.clone();
        g.add_entry_await(ledger_id, entry_id, lac, payload, master_key)
            .await
    } else {
        tokio::task::spawn_blocking(move || {
            bookie.add_entry(ledger_id, entry_id, lac, &payload, &master_key)
        })
        .await
        .map_err(|e| Error::Internal(format!("add_entry blocking join: {e}")))?
    }
}

/// Whether a race helper should keep collecting replies or stop early.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RaceDecision {
    Continue,
    Done,
}

/// Contact each present target on a scoped thread; join all before return.
fn parallel_on<T: Send>(
    bookies: &HashMap<BookieId, &dyn Bookie>,
    targets: &[BookieId],
    op: impl Fn(&dyn Bookie) -> T + Sync,
) -> Vec<(BookieId, T)> {
    std::thread::scope(|scope| {
        let op = &op;
        let mut handles = Vec::with_capacity(targets.len());
        for id in targets {
            let Some(bookie) = bookies.get(id) else {
                continue;
            };
            let bookie = *bookie;
            let id = id.clone();
            handles.push(scope.spawn(move || (id, op(bookie))));
        }
        handles
            .into_iter()
            .map(|h| h.join().expect("bookie parallel join"))
            .collect()
    })
}

/// Race borrowed bookie handles on scoped threads (recovery / fence; joins all).
///
/// Hot append uses [`race_write_acks`] (Qa early return). This helper still joins
/// every worker before return — preferred when correctness needs a quiescent set.
///
/// Steps:
/// 1. Spawn `op(bookie)` per present target inside `thread::scope`.
/// 2. Recv replies; stop collecting when `decide` returns [`RaceDecision::Done`].
/// 3. Join all workers before return (stragglers do not outlive the call).
fn parallel_race_join<T: Send, R>(
    bookies: &HashMap<BookieId, &dyn Bookie>,
    targets: &[BookieId],
    op: impl Fn(&dyn Bookie) -> T + Sync,
    mut decide: impl FnMut(BookieId, T, &mut R) -> RaceDecision,
    mut state: R,
) -> R {
    std::thread::scope(|scope| {
        let op = &op;
        let (tx, rx) = mpsc::channel();
        let mut launched = 0usize;
        for id in targets {
            let Some(bookie) = bookies.get(id) else {
                continue;
            };
            let bookie = *bookie;
            let id = id.clone();
            let tx = tx.clone();
            scope.spawn(move || {
                let _ = tx.send((id, op(bookie)));
            });
            launched += 1;
        }
        drop(tx);
        for _ in 0..launched {
            let Ok((id, value)) = rx.recv() else {
                break;
            };
            if matches!(decide(id, value, &mut state), RaceDecision::Done) {
                break;
            }
        }
        state
    })
}

/// Conclude success at `Qa` (or a hard error); Qw stragglers drain in the background.
///
/// Sync bridge for tests / [`PipelineWriter`]. Prefer [`race_write_acks_async`] on the
/// produce hot path.
///
/// Steps:
/// 1. Blocking-acquire one [`qw_tail_sem`] permit (held until the last replica finishes).
/// 2. Schedule one job per write-set bookie on the small **RPC** bridge pool; each runs
///    `op` and sends the result (permit [`Arc`] drops with the last worker).
/// 3. Collect replies until `Qa` acks or a hard error (`Conflict` / `Unauthorized`).
/// 4. On Qa success or hard error, **return immediately** — do not join slow Qw tails.
/// 5. Soft errors / `Fenced` keep collecting; if every reply arrives without Qa, map to
///    `Fenced` / `NotEnoughBookies`. Recovery still uses [`parallel_race_join`].
fn race_write_acks(
    bookies: &HashMap<BookieId, Arc<dyn Bookie>>,
    targets: &[BookieId],
    ledger_id: LedgerId,
    qa: usize,
    op: impl Fn(&dyn Bookie) -> Result<()> + Send + Sync + 'static,
) -> Result<usize> {
    let present: Vec<(BookieId, Arc<dyn Bookie>)> = targets
        .iter()
        .filter_map(|id| bookies.get(id).map(|b| (id.clone(), Arc::clone(b))))
        .collect();
    let launched = present.len();
    if launched == 0 {
        return Err(Error::NotEnoughBookies);
    }

    let permit = Arc::new(
        qw_tail_sem()
            .blocking_acquire_owned()
            .expect("qw tail semaphore closed"),
    );

    let (tx, rx) = mpsc::channel();
    let op = Arc::new(op);
    for (i, (id, bookie)) in present.into_iter().enumerate() {
        let tx = tx.clone();
        let op = Arc::clone(&op);
        let permit = Arc::clone(&permit);
        if !blocking_pool::schedule_rpc_job(move || {
            let res = op(bookie.as_ref());
            let _ = tx.send((id, res));
            drop(permit);
        }) {
            return Err(Error::Internal(format!(
                "rpc worker pool closed after scheduling {i}/{launched}"
            )));
        }
    }
    drop(tx);
    drop(permit);

    collect_write_acks(rx, launched, qa, ledger_id)
}

/// Async Qa race: await AddEntry futures on the caller runtime; drain Qw in background tasks.
///
/// Steps:
/// 1. Await one [`qw_tail_sem`] permit (shared with the sync bridge).
/// 2. Wrap payload / master_key once as [`Bytes`] so per-replica fanout clones are
///    refcount bumps (prost still copies into `Vec` at the request boundary).
/// 3. `tokio::spawn` one task per write-set bookie running [`add_entry_on_bookie`].
/// 4. Collect via mpsc until `Qa` or hard error; return without joining Qw tails.
/// 5. Permit stays alive in task [`Arc`]s until the last replica completes.
async fn race_write_acks_async(
    bookies: &HashMap<BookieId, Arc<dyn Bookie>>,
    targets: &[BookieId],
    ledger_id: LedgerId,
    entry_id: EntryId,
    lac: i64,
    payload: Bytes,
    master_key: Bytes,
    qa: usize,
) -> Result<usize> {
    let present: Vec<(BookieId, Arc<dyn Bookie>)> = targets
        .iter()
        .filter_map(|id| bookies.get(id).map(|b| (id.clone(), Arc::clone(b))))
        .collect();
    let launched = present.len();
    if launched == 0 {
        return Err(Error::NotEnoughBookies);
    }

    let permit = Arc::new(
        qw_tail_sem()
            .acquire_owned()
            .await
            .map_err(|_| Error::Internal("qw tail semaphore closed".into()))?,
    );

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    for (id, bookie) in present {
        let tx = tx.clone();
        let permit = Arc::clone(&permit);
        let payload = payload.clone();
        let master_key = master_key.clone();
        tokio::spawn(async move {
            let res =
                add_entry_on_bookie(bookie, ledger_id, entry_id, lac, payload, master_key).await;
            let _ = tx.send((id, res));
            drop(permit);
        });
    }
    drop(tx);
    drop(permit);

    collect_write_acks_async(&mut rx, launched, qa, ledger_id).await
}

fn collect_write_acks(
    rx: mpsc::Receiver<(BookieId, Result<()>)>,
    launched: usize,
    qa: usize,
    ledger_id: LedgerId,
) -> Result<usize> {
    let mut acks = 0usize;
    let mut saw_fence = false;
    let mut heard = 0usize;
    while heard < launched {
        let Ok((_id, res)) = rx.recv() else {
            break;
        };
        heard += 1;
        match res {
            Ok(()) => {
                acks += 1;
                if acks >= qa {
                    return Ok(acks);
                }
            }
            Err(Error::Fenced(_)) => {
                saw_fence = true;
            }
            Err(e @ Error::Conflict { .. }) | Err(e @ Error::Unauthorized(_)) => {
                return Err(e);
            }
            Err(_) => {}
        }
    }
    if acks >= qa {
        Ok(acks)
    } else if saw_fence {
        Err(Error::Fenced(ledger_id))
    } else {
        Err(Error::NotEnoughBookies)
    }
}

async fn collect_write_acks_async(
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<(BookieId, Result<()>)>,
    launched: usize,
    qa: usize,
    ledger_id: LedgerId,
) -> Result<usize> {
    let mut acks = 0usize;
    let mut saw_fence = false;
    let mut heard = 0usize;
    while heard < launched {
        let Some((_id, res)) = rx.recv().await else {
            break;
        };
        heard += 1;
        match res {
            Ok(()) => {
                acks += 1;
                if acks >= qa {
                    return Ok(acks);
                }
            }
            Err(Error::Fenced(_)) => {
                saw_fence = true;
            }
            Err(e @ Error::Conflict { .. }) | Err(e @ Error::Unauthorized(_)) => {
                return Err(e);
            }
            Err(_) => {}
        }
    }
    if acks >= qa {
        Ok(acks)
    } else if saw_fence {
        Err(Error::Fenced(ledger_id))
    } else {
        Err(Error::NotEnoughBookies)
    }
}

/// Move LastAddConfirmed only through a contiguous confirmed prefix.
pub fn advance_lac(lac: i64, completed: &BTreeSet<EntryId>) -> i64 {
    let mut next = if lac < 0 {
        0
    } else {
        (lac as u64).saturating_add(1)
    };
    let mut current = lac;
    while completed.contains(&next) {
        current = next as i64;
        if next == u64::MAX {
            break;
        }
        next += 1;
    }
    current
}

/// Create metadata, then `createLedger` on every ensemble member.
pub fn create_open_ledger(
    metas: &dyn LedgerMetaStore,
    bookies: &HashMap<BookieId, Arc<dyn Bookie>>,
    ledger_id: LedgerId,
    quorum: Quorum,
    ensemble: Ensemble,
    master_key: &[u8],
) -> Result<LedgerMeta> {
    let fresh = LedgerMeta::new_open(ledger_id, quorum, ensemble, master_key)?;
    let stored = match metas.create(fresh.clone()) {
        Ok(meta) => meta,
        Err(Error::AlreadyExists(_)) => {
            let existing = metas.get(ledger_id)?;
            if existing.quorum != fresh.quorum
                || existing.fragments != fresh.fragments
                || existing.master_key != fresh.master_key
            {
                return Err(Error::MetaConflict(format!(
                    "ledger {ledger_id} already exists with different parameters"
                )));
            }
            existing
        }
        Err(err) => return Err(err),
    };
    create_ledger_on_ensemble(
        bookies,
        &stored.fragments[0].ensemble,
        ledger_id,
        &stored.master_key,
    )?;
    Ok(stored)
}

/// `createLedger` on each bookie in `ensemble` (in parallel).
pub fn create_ledger_on_ensemble(
    bookies: &HashMap<BookieId, Arc<dyn Bookie>>,
    ensemble: &[BookieId],
    ledger_id: LedgerId,
    master_key: &[u8],
) -> Result<()> {
    for id in ensemble {
        if !bookies.contains_key(id) {
            return Err(Error::NotEnoughBookies);
        }
    }
    let refs = bookie_refs(bookies);
    for (_, res) in parallel_on(&refs, ensemble, |bookie| {
        bookie.create_ledger(ledger_id, master_key)
    }) {
        res?;
    }
    Ok(())
}

/// Append one entry to its write quorum. `Ok` is the number of journal acks (`>= Qa`).
///
/// Sync bridge: fans out AddEntry on the RPC OS pool. Prefer [`append_entry_async`] on
/// the produce hot path. Remaining Qw RPCs keep running; [`qw_tail_sem`] caps fanouts.
pub fn append_entry(
    bookies: &HashMap<BookieId, Arc<dyn Bookie>>,
    meta: &LedgerMeta,
    entry_id: EntryId,
    lac: i64,
    payload: &[u8],
) -> Result<usize> {
    if meta.state != MetaState::Open {
        return Err(Error::InvalidArgument(
            "append requires ledger metadata OPEN".into(),
        ));
    }
    let targets = write_set(
        &fragment_for(meta, entry_id)?.ensemble,
        meta.quorum.qw,
        entry_id,
    )?;
    let ledger_id = meta.ledger_id;
    let master_key = meta.master_key.clone();
    let payload = payload.to_vec();
    race_write_acks(
        bookies,
        &targets,
        ledger_id,
        meta.quorum.qa as usize,
        move |bookie| bookie.add_entry(ledger_id, entry_id, lac, &payload, &master_key),
    )
}

/// Async append: await AddEntry on the caller Tokio runtime; return at Qa.
///
/// Steps:
/// 1. Require metadata `OPEN`; compute write-set for `entry_id`.
/// 2. [`race_write_acks_async`]: fan out [`add_entry_on_bookie`], return at Qa.
/// 3. Qw tails continue as background tasks; [`ENV_QW_TAIL`] caps concurrent fanouts
///    (semaphore permits, not OS threads).
///
/// Returns ack count (`>= Qa`). Same error semantics as [`append_entry`].
pub async fn append_entry_async(
    bookies: &HashMap<BookieId, Arc<dyn Bookie>>,
    meta: &LedgerMeta,
    entry_id: EntryId,
    lac: i64,
    payload: &[u8],
) -> Result<usize> {
    append_entry_bytes(
        bookies,
        meta,
        entry_id,
        lac,
        Bytes::copy_from_slice(payload),
    )
    .await
}

/// Same as [`append_entry_async`] but the payload is already a shared [`Bytes`] buffer.
///
/// Steps: same as [`append_entry_async`]; replica fanout clones `payload` by refcount.
pub async fn append_entry_bytes(
    bookies: &HashMap<BookieId, Arc<dyn Bookie>>,
    meta: &LedgerMeta,
    entry_id: EntryId,
    lac: i64,
    payload: Bytes,
) -> Result<usize> {
    if meta.state != MetaState::Open {
        return Err(Error::InvalidArgument(
            "append requires ledger metadata OPEN".into(),
        ));
    }
    let targets = write_set(
        &fragment_for(meta, entry_id)?.ensemble,
        meta.quorum.qw,
        entry_id,
    )?;
    race_write_acks_async(
        bookies,
        &targets,
        meta.ledger_id,
        entry_id,
        lac,
        payload,
        Bytes::copy_from_slice(&meta.master_key),
        meta.quorum.qa as usize,
    )
    .await
}

/// Read one entry from its write set. One matching copy is enough.
pub fn read_entry(
    bookies: &HashMap<BookieId, &dyn Bookie>,
    meta: &LedgerMeta,
    entry_id: EntryId,
) -> Result<Entry> {
    match probe_entry(bookies, meta, entry_id, /*fence=*/ false)? {
        Some(entry) => Ok(entry),
        None => Err(Error::NoSuchEntry {
            ledger_id: meta.ledger_id,
            entry_id,
        }),
    }
}

/// Async [`read_entry`]: fan out ReadEntry on the write set; one matching copy is enough.
///
/// Steps:
/// 1. Resolve the write-set for `entry_id`.
/// 2. Concurrently read each present bookie via [`read_entry_on_bookie`] (true gRPC await
///    when the replica is [`GrpcBookie`]; otherwise `spawn_blocking`).
/// 3. Merge replies with the same presence / conflict / absence rules as [`probe_entry`].
///
/// Returns [`Error::NoSuchEntry`] when every reachable replica reports absence.
pub async fn read_entry_async(
    bookies: &HashMap<BookieId, Arc<dyn Bookie>>,
    meta: &LedgerMeta,
    entry_id: EntryId,
) -> Result<Entry> {
    match probe_entry_async(bookies, meta, entry_id).await? {
        Some(entry) => Ok(entry),
        None => Err(Error::NoSuchEntry {
            ledger_id: meta.ledger_id,
            entry_id,
        }),
    }
}

/// Async range read: contiguous prefix starting at `from_entry_id`, at most `max` entries.
///
/// Steps:
/// 1. Return an empty vec when `max == 0`.
/// 2. Collect every ensemble member covering `[from, from+max)` so striping cannot
///    hide an entry that lives on a later write-set bookie.
/// 3. Fan out [`read_entries_on_bookie`] (true gRPC await when the replica is
///    [`GrpcBookie`]; otherwise `spawn_blocking`).
/// 4. Merge by `entry_id`; a payload mismatch is [`Error::Conflict`].
/// 5. Walk the contiguous prefix from `from_entry_id` and stop at the first missing id.
///
/// When the prefix is empty:
/// - every write-set replica of `from_entry_id` confirmed absence → empty vec
/// - any replica down or missing from `bookies` → [`Error::NotEnoughBookies`]
///
/// A partial prefix is returned when later ids are missing; callers that already
/// know LastAddConfirmed may fill the remainder with [`read_entry_async`].
pub async fn read_entries_async(
    bookies: &HashMap<BookieId, Arc<dyn Bookie>>,
    meta: &LedgerMeta,
    from_entry_id: EntryId,
    max: usize,
) -> Result<Vec<Entry>> {
    if max == 0 {
        return Ok(Vec::new());
    }
    let last = from_entry_id.saturating_add((max as u64).saturating_sub(1));
    let targets = range_ensemble(meta, from_entry_id, last)?;
    let mut missing = 0usize;
    let mut handles = Vec::with_capacity(targets.len());
    for id in &targets {
        match bookies.get(id) {
            Some(b) => {
                let bookie = Arc::clone(b);
                let ledger_id = meta.ledger_id;
                handles.push(tokio::spawn(async move {
                    read_entries_on_bookie(bookie, ledger_id, from_entry_id, max).await
                }));
            }
            None => missing += 1,
        }
    }
    let mut results = Vec::with_capacity(handles.len());
    for h in handles {
        results.push(
            h.await
                .map_err(|e| Error::Internal(format!("read_entries join: {e}")))?,
        );
    }
    let mut merged: HashMap<EntryId, Entry> = HashMap::new();
    let mut any_down = missing > 0;
    let mut any_ok = false;
    if results.len() + missing < targets.len() {
        any_down = true;
    }
    for res in results {
        match res {
            Ok(entries) => {
                any_ok = true;
                for entry in entries {
                    if entry.entry_id < from_entry_id || entry.entry_id > last {
                        continue;
                    }
                    if let Some(previous) = merged.get(&entry.entry_id) {
                        if previous.payload != entry.payload {
                            return Err(Error::Conflict {
                                ledger_id: meta.ledger_id,
                                entry_id: entry.entry_id,
                            });
                        }
                    } else {
                        merged.insert(entry.entry_id, entry);
                    }
                }
            }
            Err(Error::Unauthorized(_)) => return Err(Error::Unauthorized(meta.ledger_id)),
            Err(Error::NoSuchEntry { .. } | Error::NotFound(_)) => {}
            Err(_) => any_down = true,
        }
    }
    let mut out = Vec::with_capacity(max);
    for i in 0..max {
        let id = from_entry_id.saturating_add(i as u64);
        match merged.remove(&id) {
            Some(entry) => out.push(entry),
            None => break,
        }
    }
    if !out.is_empty() {
        return Ok(out);
    }
    if any_down || !any_ok {
        return Err(Error::NotEnoughBookies);
    }
    Ok(Vec::new())
}

/// Unique ensemble members that may hold any id in `[from, last]` (inclusive).
fn range_ensemble(meta: &LedgerMeta, from: EntryId, last: EntryId) -> Result<Vec<BookieId>> {
    if meta.fragments.is_empty() {
        return Err(Error::InvalidArgument("ledger has no fragments".into()));
    }
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for fragment in &meta.fragments {
        let frag_last = meta
            .fragments
            .iter()
            .filter(|f| f.first_entry_id > fragment.first_entry_id)
            .map(|f| f.first_entry_id.saturating_sub(1))
            .min()
            .unwrap_or(u64::MAX);
        if frag_last < from || fragment.first_entry_id > last {
            continue;
        }
        for id in &fragment.ensemble {
            if seen.insert(id.clone()) {
                out.push(id.clone());
            }
        }
    }
    if out.is_empty() {
        // Range starts before the first fragment or after a malformed chain:
        // fall back to the fragment that owns `from` so callers still probe.
        out = fragment_for(meta, from)?.ensemble.clone();
    }
    Ok(out)
}

/// ReadEntries on one bookie: await tonic when [`GrpcBookie`], else `spawn_blocking`.
///
/// Steps:
/// 1. Downcast to [`GrpcBookie`] via [`Bookie::as_any`].
/// 2. If grpc → [`GrpcBookie::read_entries_await`] on the caller runtime.
/// 3. Else run [`Bookie::read_entries`] on the blocking pool.
async fn read_entries_on_bookie(
    bookie: Arc<dyn Bookie>,
    ledger_id: LedgerId,
    from_entry_id: EntryId,
    max: usize,
) -> Result<Vec<Entry>> {
    if let Some(g) = bookie.as_any().downcast_ref::<GrpcBookie>() {
        let g = g.clone();
        g.read_entries_await(ledger_id, from_entry_id, max).await
    } else {
        tokio::task::spawn_blocking(move || bookie.read_entries(ledger_id, from_entry_id, max))
            .await
            .map_err(|e| Error::Internal(format!("read_entries blocking join: {e}")))?
    }
}

/// ReadEntry on one bookie: await tonic when [`GrpcBookie`], else `spawn_blocking`.
///
/// Steps:
/// 1. Downcast to [`GrpcBookie`] via [`Bookie::as_any`].
/// 2. If grpc → [`GrpcBookie::read_entry_await`] on the caller runtime.
/// 3. Else run [`Bookie::read_entry`] on the blocking pool.
async fn read_entry_on_bookie(
    bookie: Arc<dyn Bookie>,
    ledger_id: LedgerId,
    entry_id: EntryId,
) -> Result<Entry> {
    if let Some(g) = bookie.as_any().downcast_ref::<GrpcBookie>() {
        let g = g.clone();
        g.read_entry_await(ledger_id, entry_id).await
    } else {
        tokio::task::spawn_blocking(move || bookie.read_entry(ledger_id, entry_id))
            .await
            .map_err(|e| Error::Internal(format!("read_entry blocking join: {e}")))?
    }
}

/// Async counterpart of [`probe_entry`] without fence (consume hot path).
async fn probe_entry_async(
    bookies: &HashMap<BookieId, Arc<dyn Bookie>>,
    meta: &LedgerMeta,
    entry_id: EntryId,
) -> Result<Option<Entry>> {
    let targets = write_set(
        &fragment_for(meta, entry_id)?.ensemble,
        meta.quorum.qw,
        entry_id,
    )?;
    let mut missing = 0usize;
    let mut handles = Vec::with_capacity(targets.len());
    for id in &targets {
        match bookies.get(id) {
            Some(b) => {
                let bookie = Arc::clone(b);
                let ledger_id = meta.ledger_id;
                handles.push(tokio::spawn(async move {
                    read_entry_on_bookie(bookie, ledger_id, entry_id).await
                }));
            }
            None => missing += 1,
        }
    }
    let mut results = Vec::with_capacity(handles.len());
    for h in handles {
        results.push(
            h.await
                .map_err(|e| Error::Internal(format!("read_entry join: {e}")))?,
        );
    }
    let mut found: Option<Entry> = None;
    let mut any_down = missing > 0;
    let mut any_absence = false;
    if results.len() + missing < targets.len() {
        any_down = true;
    }
    for res in results {
        match res {
            Ok(entry) => {
                if let Some(previous) = &found {
                    if previous.payload != entry.payload {
                        return Err(Error::Conflict {
                            ledger_id: meta.ledger_id,
                            entry_id,
                        });
                    }
                } else {
                    found = Some(entry);
                }
            }
            Err(Error::Unauthorized(_)) => return Err(Error::Unauthorized(meta.ledger_id)),
            Err(Error::NoSuchEntry { .. } | Error::NotFound(_)) => any_absence = true,
            Err(_) => any_down = true,
        }
    }
    if found.is_some() {
        return Ok(found);
    }
    if any_down || !any_absence {
        return Err(Error::NotEnoughBookies);
    }
    Ok(None)
}

/// Append a fragment while metadata is OPEN. Does not create the ledger on new bookies.
pub fn change_ensemble(
    metas: &dyn LedgerMetaStore,
    ledger_id: LedgerId,
    first_entry_id: EntryId,
    ensemble: Ensemble,
) -> Result<LedgerMeta> {
    for _ in 0..CAS_ATTEMPTS {
        let meta = metas.get(ledger_id)?;
        if meta.state != MetaState::Open {
            return Err(Error::InvalidArgument(
                "ensemble change requires ledger metadata OPEN".into(),
            ));
        }
        validate_ensemble(&ensemble, meta.quorum)?;
        let last = meta
            .fragments
            .last()
            .ok_or_else(|| Error::InvalidArgument("ledger has no fragments".into()))?;
        if first_entry_id <= last.first_entry_id {
            return Err(Error::InvalidArgument(
                "new fragment must start after the current fragment".into(),
            ));
        }
        let mut next = meta.clone();
        next.fragments.push(crate::types::Fragment {
            first_entry_id,
            ensemble: ensemble.clone(),
        });
        match metas.compare_and_swap(meta.meta_version, next) {
            Ok(stored) => return Ok(stored),
            Err(Error::VersionConflict(_)) => continue,
            Err(err) => return Err(err),
        }
    }
    Err(Error::MetaConflict(format!(
        "ensemble change on {ledger_id} did not converge"
    )))
}

/// Writer close: CAS metadata to CLOSED. Does not fence bookies.
pub fn close_ledger(
    metas: &dyn LedgerMetaStore,
    ledger_id: LedgerId,
    last_entry_id: i64,
) -> Result<i64> {
    if last_entry_id < -1 {
        return Err(Error::InvalidArgument("last_entry_id must be >= -1".into()));
    }
    for _ in 0..CAS_ATTEMPTS {
        let meta = metas.get(ledger_id)?;
        match meta.state {
            MetaState::Closed => {
                if meta.last_entry_id == last_entry_id {
                    return Ok(last_entry_id);
                }
                return Err(Error::MetaConflict(format!(
                    "ledger {ledger_id} closed at {} not {last_entry_id}",
                    meta.last_entry_id
                )));
            }
            MetaState::InRecovery => {
                return Err(Error::InvalidArgument(
                    "ledger is in recovery; finish recover_ledger".into(),
                ));
            }
            MetaState::Open => {
                let mut next = meta.clone();
                next.state = MetaState::Closed;
                next.last_entry_id = last_entry_id;
                match metas.compare_and_swap(meta.meta_version, next) {
                    Ok(_) => return Ok(last_entry_id),
                    Err(Error::VersionConflict(_)) => continue,
                    Err(err) => return Err(err),
                }
            }
        }
    }
    Err(Error::MetaConflict(format!(
        "close of {ledger_id} did not converge"
    )))
}

/// Fence until coverage, then forward-scan with fenced recovery reads (BK #2614),
/// repair with recovery adds, CAS CLOSED.
pub fn recover_ledger(
    metas: &dyn LedgerMetaStore,
    bookies: &HashMap<BookieId, Arc<dyn Bookie>>,
    ledger_id: LedgerId,
) -> Result<i64> {
    let refs = bookie_refs(bookies);
    for _ in 0..CAS_ATTEMPTS {
        match recover_once(metas, &refs, ledger_id)? {
            RecoverStep::Done(last) => return Ok(last),
            RecoverStep::Retry => continue,
        }
    }
    Err(Error::MetaConflict(format!(
        "recover of {ledger_id} did not converge"
    )))
}

/// Single-writer handle. Appends wait for Qa before the next entry id is issued.
pub struct LedgerWriter<'a> {
    metas: &'a dyn LedgerMetaStore,
    bookies: &'a HashMap<BookieId, Arc<dyn Bookie>>,
    meta: LedgerMeta,
    next: u64,
    lac: i64,
}

impl<'a> LedgerWriter<'a> {
    /// Create an open ledger and a writer positioned at entry 0.
    pub fn create(
        metas: &'a dyn LedgerMetaStore,
        bookies: &'a HashMap<BookieId, Arc<dyn Bookie>>,
        ledger_id: LedgerId,
        quorum: Quorum,
        ensemble: Ensemble,
        master_key: &[u8],
    ) -> Result<Self> {
        let meta = create_open_ledger(metas, bookies, ledger_id, quorum, ensemble, master_key)?;
        Ok(Self {
            metas,
            bookies,
            meta,
            next: 0,
            lac: -1,
        })
    }

    /// Metadata this writer last observed.
    pub fn meta(&self) -> &LedgerMeta {
        &self.meta
    }

    /// LastAddConfirmed this writer has released. `-1` before the first successful append.
    pub fn lac(&self) -> i64 {
        self.lac
    }

    /// Next entry id that will be assigned.
    pub fn next_entry_id(&self) -> u64 {
        self.next
    }

    /// Append one payload. The entry piggybacks the previous LAC; LAC advances after Qa acks.
    pub fn append(&mut self, payload: &[u8]) -> Result<EntryId> {
        let entry_id = self.next;
        append_entry(self.bookies, &self.meta, entry_id, self.lac, payload)?;
        self.next = entry_id
            .checked_add(1)
            .ok_or_else(|| Error::InvalidArgument("entry id overflow".into()))?;
        self.lac = entry_id as i64;
        Ok(entry_id)
    }

    /// Read one entry through the current ensemble.
    pub fn read(&self, entry_id: EntryId) -> Result<Entry> {
        let refs = bookie_refs(self.bookies);
        read_entry(&refs, &self.meta, entry_id)
    }

    /// Switch ensemble at `first_entry_id` and create the ledger on the new bookies.
    ///
    /// `first_entry_id` must equal [`Self::next_entry_id`] so no issued entry is
    /// retargeted (BK #4924).
    pub fn change_ensemble(&mut self, first_entry_id: EntryId, ensemble: Ensemble) -> Result<()> {
        if first_entry_id != self.next {
            return Err(Error::InvalidArgument(format!(
                "ensemble change first_entry_id {first_entry_id} must equal next {}",
                self.next
            )));
        }
        let meta = change_ensemble(self.metas, self.meta.ledger_id, first_entry_id, ensemble)?;
        let newest = meta
            .fragments
            .last()
            .ok_or_else(|| Error::InvalidArgument("ledger has no fragments".into()))?;
        create_ledger_on_ensemble(
            self.bookies,
            &newest.ensemble,
            self.meta.ledger_id,
            &self.meta.master_key,
        )?;
        self.meta = meta;
        Ok(())
    }

    /// Seal metadata at the writer's LAC.
    pub fn close(self) -> Result<i64> {
        close_ledger(self.metas, self.meta.ledger_id, self.lac)
    }
}

enum RecoverStep {
    Done(i64),
    Retry,
}

fn recover_once(
    metas: &dyn LedgerMetaStore,
    bookies: &HashMap<BookieId, &dyn Bookie>,
    ledger_id: LedgerId,
) -> Result<RecoverStep> {
    let meta = metas.get(ledger_id)?;
    if meta.state == MetaState::Closed {
        return Ok(RecoverStep::Done(meta.last_entry_id));
    }
    if meta.state == MetaState::Open {
        let mut next = meta.clone();
        next.state = MetaState::InRecovery;
        match metas.compare_and_swap(meta.meta_version, next) {
            Ok(_) => {}
            Err(Error::VersionConflict(_)) => return Ok(RecoverStep::Retry),
            Err(err) => return Err(err),
        }
    }

    let meta = metas.get(ledger_id)?;
    if meta.state == MetaState::Closed {
        return Ok(RecoverStep::Done(meta.last_entry_id));
    }
    fence_to_coverage(bookies, &meta)?;
    let max_lac = max_lac(bookies, &meta)?;
    let last = scan_tail(bookies, &meta, max_lac)?;

    let meta = metas.get(ledger_id)?;
    if meta.state == MetaState::Closed {
        return Ok(RecoverStep::Done(meta.last_entry_id));
    }
    if meta.state != MetaState::InRecovery {
        return Ok(RecoverStep::Retry);
    }
    let mut next = meta.clone();
    next.state = MetaState::Closed;
    next.last_entry_id = last;
    match metas.compare_and_swap(meta.meta_version, next) {
        Ok(_) => Ok(RecoverStep::Done(last)),
        Err(Error::VersionConflict(_)) => {
            let current = metas.get(ledger_id)?;
            if current.state == MetaState::Closed {
                Ok(RecoverStep::Done(current.last_entry_id))
            } else {
                Ok(RecoverStep::Retry)
            }
        }
        Err(err) => Err(err),
    }
}

fn fence_to_coverage(bookies: &HashMap<BookieId, &dyn Bookie>, meta: &LedgerMeta) -> Result<()> {
    let mut seen = HashSet::new();
    let mut targets = Vec::new();
    for fragment in &meta.fragments {
        for id in &fragment.ensemble {
            if seen.insert(id.clone()) {
                targets.push(id.clone());
            }
        }
    }
    struct Acc {
        fenced: HashSet<BookieId>,
        hard_err: Option<Error>,
        covered: bool,
    }
    // Scoped race: stop collecting once write-quorum coverage is met, then join.
    let Acc {
        hard_err,
        covered,
        ..
    } = parallel_race_join(
        bookies,
        &targets,
        |bookie| bookie.fence_ledger(meta.ledger_id, &meta.master_key),
        |id, res, acc: &mut Acc| {
            match res {
                Ok(()) => {
                    acc.fenced.insert(id);
                }
                Err(Error::Unauthorized(_)) => {
                    acc.hard_err = Some(Error::Unauthorized(meta.ledger_id));
                    return RaceDecision::Done;
                }
                Err(_) => {}
            }
            let ok = meta
                .fragments
                .iter()
                .all(|frag| write_quorum_covered(&frag.ensemble, meta.quorum, &acc.fenced));
            if ok {
                acc.covered = true;
                RaceDecision::Done
            } else {
                RaceDecision::Continue
            }
        },
        Acc {
            fenced: HashSet::new(),
            hard_err: None,
            covered: false,
        },
    );
    if let Some(err) = hard_err {
        return Err(err);
    }
    if covered {
        Ok(())
    } else {
        Err(Error::NotEnoughBookies)
    }
}

fn max_lac(bookies: &HashMap<BookieId, &dyn Bookie>, meta: &LedgerMeta) -> Result<i64> {
    let ensemble = &meta
        .fragments
        .last()
        .ok_or_else(|| Error::InvalidArgument("ledger has no fragments".into()))?
        .ensemble;
    let results = parallel_on(bookies, ensemble, |bookie| {
        bookie.read_last_confirmed(meta.ledger_id)
    });
    let mut heard = 0usize;
    let mut max_lac = -1i64;
    for (_, res) in results {
        match res {
            Ok(lac) => {
                heard += 1;
                if lac > max_lac {
                    max_lac = lac;
                }
            }
            Err(Error::NotFound(_)) => heard += 1,
            Err(_) => {}
        }
    }
    if heard < meta.quorum.qa as usize {
        return Err(Error::NotEnoughBookies);
    }
    if max_lac < -1 {
        max_lac = -1;
    }
    Ok(max_lac)
}

fn scan_tail(
    bookies: &HashMap<BookieId, &dyn Bookie>,
    meta: &LedgerMeta,
    max_lac: i64,
) -> Result<i64> {
    let mut last = max_lac;
    let mut entry_id = if max_lac < 0 {
        0
    } else {
        u64::try_from(max_lac)
            .map_err(|_| Error::InvalidArgument("lac does not fit in entry id".into()))?
            .saturating_add(1)
    };
    loop {
        if i64::try_from(entry_id).is_err() {
            return Err(Error::InvalidArgument("entry id exceeds i64".into()));
        }
        // Fence-on-read (BK #2614 / RecoveryReadsFence).
        match probe_entry(bookies, meta, entry_id, /*fence=*/ true)? {
            None => return Ok(last),
            Some(entry) => {
                repair(bookies, meta, &entry)?;
                last = entry_id as i64;
                entry_id = entry_id
                    .checked_add(1)
                    .ok_or_else(|| Error::InvalidArgument("entry id overflow".into()))?;
            }
        }
    }
}

/// When `fence` is true (ledger recovery), each contacted bookie is fenced before
/// the read so a NoSuchEntry answer cannot later flip to a successful add.
fn probe_entry(
    bookies: &HashMap<BookieId, &dyn Bookie>,
    meta: &LedgerMeta,
    entry_id: EntryId,
    fence: bool,
) -> Result<Option<Entry>> {
    let targets = write_set(
        &fragment_for(meta, entry_id)?.ensemble,
        meta.quorum.qw,
        entry_id,
    )?;
    let mut found: Option<Entry> = None;
    let mut any_down = false;
    let mut any_absence = false;
    let mut missing = 0usize;
    for id in &targets {
        if !bookies.contains_key(id) {
            missing += 1;
            any_down = true;
        }
    }
    let results = parallel_on(bookies, &targets, |bookie| {
        if fence {
            if let Err(err) = bookie.fence_ledger(meta.ledger_id, &meta.master_key) {
                return Err(err);
            }
        }
        bookie.read_entry(meta.ledger_id, entry_id)
    });
    if results.len() + missing < targets.len() {
        any_down = true;
    }
    for (_, res) in results {
        match res {
            Ok(entry) => {
                if let Some(previous) = &found {
                    if previous.payload != entry.payload {
                        return Err(Error::Conflict {
                            ledger_id: meta.ledger_id,
                            entry_id,
                        });
                    }
                } else {
                    found = Some(entry);
                }
            }
            Err(Error::Unauthorized(_)) => return Err(Error::Unauthorized(meta.ledger_id)),
            Err(Error::NoSuchEntry { .. } | Error::NotFound(_)) => any_absence = true,
            Err(_) => any_down = true,
        }
    }
    if found.is_some() {
        return Ok(found);
    }
    if any_down || !any_absence {
        return Err(Error::NotEnoughBookies);
    }
    Ok(None)
}

fn repair(
    bookies: &HashMap<BookieId, &dyn Bookie>,
    meta: &LedgerMeta,
    entry: &Entry,
) -> Result<()> {
    let targets = write_set(
        &fragment_for(meta, entry.entry_id)?.ensemble,
        meta.quorum.qw,
        entry.entry_id,
    )?;
    // Recovery path: join scoped workers (correctness over race-pool early return).
    let qa = meta.quorum.qa as usize;
    struct Acc {
        acks: usize,
        saw_fence: bool,
        hard_err: Option<Error>,
    }
    let Acc {
        acks,
        saw_fence,
        hard_err,
    } = parallel_race_join(
        bookies,
        &targets,
        |bookie| {
            bookie.recovery_add_entry(
                meta.ledger_id,
                entry.entry_id,
                entry.lac,
                &entry.payload,
                &meta.master_key,
            )
        },
        |_id, res, acc: &mut Acc| match res {
            Ok(()) => {
                acc.acks += 1;
                if acc.acks >= qa {
                    RaceDecision::Done
                } else {
                    RaceDecision::Continue
                }
            }
            Err(Error::Fenced(_)) => {
                acc.saw_fence = true;
                RaceDecision::Continue
            }
            Err(e @ Error::Conflict { .. }) | Err(e @ Error::Unauthorized(_)) => {
                acc.hard_err = Some(e);
                RaceDecision::Done
            }
            Err(_) => RaceDecision::Continue,
        },
        Acc {
            acks: 0,
            saw_fence: false,
            hard_err: None,
        },
    );
    if let Some(err) = hard_err {
        return Err(err);
    }
    if acks >= qa {
        Ok(())
    } else if saw_fence {
        Err(Error::Fenced(meta.ledger_id))
    } else {
        Err(Error::NotEnoughBookies)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::MemoryBookie;
    use crate::meta::MemoryMetaStore;

    const KEY: &[u8] = b"k";

    struct Cluster {
        bookies: Vec<Arc<MemoryBookie>>,
        ids: Vec<BookieId>,
    }

    impl Cluster {
        fn new(n: usize) -> Self {
            Self {
                bookies: (0..n).map(|_| Arc::new(MemoryBookie::new())).collect(),
                ids: (0..n).map(|i| format!("b{i}")).collect(),
            }
        }

        fn map_arc(&self) -> HashMap<BookieId, Arc<dyn Bookie>> {
            self.ids
                .iter()
                .cloned()
                .zip(
                    self.bookies
                        .iter()
                        .map(|bookie| Arc::clone(bookie) as Arc<dyn Bookie>),
                )
                .collect()
        }
    }

    fn quorum(e: u32, qw: u32, qa: u32) -> Quorum {
        Quorum { e, qw, qa }
    }

    #[test]
    fn lac_does_not_skip_holes() {
        assert_eq!(advance_lac(-1, &BTreeSet::from([0, 1, 3])), 1);
        assert_eq!(advance_lac(1, &BTreeSet::from([0, 1, 2, 3])), 3);
    }

    #[test]
    fn writer_appends_and_closes() {
        let cluster = Cluster::new(3);
        let bookies = cluster.map_arc();
        let metas = MemoryMetaStore::new();
        let mut writer = LedgerWriter::create(
            &metas,
            &bookies,
            1,
            quorum(3, 3, 2),
            cluster.ids.clone(),
            KEY,
        )
        .unwrap();
        assert_eq!(writer.append(b"a").unwrap(), 0);
        assert_eq!(writer.append(b"b").unwrap(), 1);
        assert_eq!(writer.lac(), 1);
        assert_eq!(writer.read(1).unwrap().payload, b"b");
        assert_eq!(writer.close().unwrap(), 1);
        assert_eq!(metas.get(1).unwrap().state, MetaState::Closed);
    }

    #[test]
    fn dirty_tail_on_one_bookie_is_repaired() {
        let cluster = Cluster::new(3);
        let bookies = cluster.map_arc();
        let metas = MemoryMetaStore::new();
        let meta = create_open_ledger(
            &metas,
            &bookies,
            1,
            quorum(3, 3, 2),
            cluster.ids.clone(),
            KEY,
        )
        .unwrap();
        append_entry(&bookies, &meta, 0, -1, b"a").unwrap();
        append_entry(&bookies, &meta, 1, 0, b"b").unwrap();
        cluster.bookies[0]
            .add_entry(1, 2, 0, b"dirty", KEY)
            .unwrap();
        assert_eq!(recover_ledger(&metas, &bookies, 1).unwrap(), 2);
        for bookie in &cluster.bookies {
            assert_eq!(bookie.read_entry(1, 2).unwrap().payload, b"dirty");
        }
    }

    #[test]
    fn hole_stops_the_scan() {
        let cluster = Cluster::new(1);
        let bookies = cluster.map_arc();
        let metas = MemoryMetaStore::new();
        let meta =
            create_open_ledger(&metas, &bookies, 1, Quorum::ONE, cluster.ids.clone(), KEY).unwrap();
        append_entry(&bookies, &meta, 0, -1, b"a").unwrap();
        cluster.bookies[0].add_entry(1, 5, 0, b"skip", KEY).unwrap();
        assert_eq!(recover_ledger(&metas, &bookies, 1).unwrap(), 0);
    }

    #[test]
    fn fenced_quorum_blocks_old_writer() {
        let cluster = Cluster::new(3);
        let bookies = cluster.map_arc();
        let metas = MemoryMetaStore::new();
        let meta = create_open_ledger(
            &metas,
            &bookies,
            1,
            quorum(3, 3, 2),
            cluster.ids.clone(),
            KEY,
        )
        .unwrap();
        append_entry(&bookies, &meta, 0, -1, b"a").unwrap();
        cluster.bookies[0].fence_ledger(1, KEY).unwrap();
        cluster.bookies[1].fence_ledger(1, KEY).unwrap();
        assert!(matches!(
            append_entry(&bookies, &meta, 1, 0, b"zombie"),
            Err(Error::Fenced(1))
        ));
        assert!(cluster.bookies[2].read_entry(1, 1).is_ok());
        assert!(cluster.bookies[0].read_entry(1, 1).is_err());
    }

    #[test]
    fn striping_places_entries_on_rotating_quorums() {
        let cluster = Cluster::new(5);
        let bookies = cluster.map_arc();
        let metas = MemoryMetaStore::new();
        let meta = create_open_ledger(
            &metas,
            &bookies,
            1,
            quorum(5, 3, 2),
            cluster.ids.clone(),
            KEY,
        )
        .unwrap();
        append_entry(&bookies, &meta, 0, -1, b"e0").unwrap();
        append_entry(&bookies, &meta, 1, 0, b"e1").unwrap();
        // Qa returns before Qw tails finish; wait for striping placement to settle.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            let b0 = cluster.bookies[0].list_entries(1).unwrap();
            let b1 = cluster.bookies[1].list_entries(1).unwrap();
            let b3 = cluster.bookies[3].list_entries(1).unwrap();
            let b4 = cluster.bookies[4].list_entries(1).unwrap();
            if b0 == vec![0] && b1 == vec![0, 1] && b3 == vec![1] && b4.is_empty() {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "striping Qw tails did not settle: b0={b0:?} b1={b1:?} b3={b3:?} b4={b4:?}"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(recover_ledger(&metas, &bookies, 1).unwrap(), 1);
    }

    #[test]
    fn missing_bookies_leave_recovery_open() {
        let cluster = Cluster::new(3);
        let bookies = cluster.map_arc();
        let metas = MemoryMetaStore::new();
        create_open_ledger(
            &metas,
            &bookies,
            1,
            quorum(3, 3, 2),
            cluster.ids.clone(),
            KEY,
        )
        .unwrap();
        let empty = HashMap::new();
        assert!(matches!(
            recover_ledger(&metas, &empty, 1),
            Err(Error::NotEnoughBookies)
        ));
        assert_eq!(metas.get(1).unwrap().state, MetaState::InRecovery);
        assert_eq!(recover_ledger(&metas, &bookies, 1).unwrap(), -1);
    }

    /// Qw=3 Qa=2: [`append_entry`] must return once two fast bookies ack, without
    /// waiting for a slow third replica (Qa early return).
    #[test]
    fn append_entry_returns_at_qa_before_slow_qw_tail() {
        use std::sync::atomic::AtomicUsize;
        use std::time::{Duration, Instant};

        #[derive(Default)]
        struct GateBookie {
            inner: MemoryBookie,
            delay_ms: AtomicUsize,
        }

        impl Bookie for GateBookie {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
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
                let d = self.delay_ms.load(std::sync::atomic::Ordering::Relaxed);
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
            fn read_entry(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
                self.inner.read_entry(ledger_id, entry_id)
            }
            fn read_entries(
                &self,
                ledger_id: LedgerId,
                from_entry_id: EntryId,
                max: usize,
            ) -> Result<Vec<Entry>> {
                self.inner.read_entries(ledger_id, from_entry_id, max)
            }
            fn list_entries(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>> {
                self.inner.list_entries(ledger_id)
            }
            fn fence_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
                self.inner.fence_ledger(ledger_id, master_key)
            }
            fn set_explicit_lac(
                &self,
                ledger_id: LedgerId,
                lac: i64,
                master_key: &[u8],
            ) -> Result<()> {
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
        let bookies: HashMap<BookieId, Arc<dyn Bookie>> = HashMap::from([
            ("b0".into(), Arc::new(MemoryBookie::new()) as Arc<dyn Bookie>),
            ("b1".into(), Arc::new(MemoryBookie::new()) as Arc<dyn Bookie>),
            ("b2".into(), slow as Arc<dyn Bookie>),
        ]);
        let metas = MemoryMetaStore::new();
        let meta = create_open_ledger(
            &metas,
            &bookies,
            1,
            quorum(3, 3, 2),
            ids,
            KEY,
        )
        .unwrap();
        let t0 = Instant::now();
        append_entry(&bookies, &meta, 0, -1, b"x").unwrap();
        assert!(
            t0.elapsed() < Duration::from_millis(80),
            "append_entry waited for slow Qw tail: {:?}",
            t0.elapsed()
        );
        // Let the slow tail finish so the process does not leak work into other tests.
        std::thread::sleep(Duration::from_millis(250));
    }

    #[tokio::test]
    async fn read_entries_async_returns_contiguous_prefix() {
        let cluster = Cluster::new(3);
        let bookies = cluster.map_arc();
        let metas = MemoryMetaStore::new();
        let meta = create_open_ledger(
            &metas,
            &bookies,
            9,
            quorum(3, 3, 2),
            cluster.ids.clone(),
            KEY,
        )
        .unwrap();
        append_entry_async(&bookies, &meta, 0, -1, b"a").await.unwrap();
        append_entry_async(&bookies, &meta, 1, 0, b"b").await.unwrap();
        append_entry_async(&bookies, &meta, 2, 1, b"c").await.unwrap();
        let got = read_entries_async(&bookies, &meta, 0, 8).await.unwrap();
        assert_eq!(got.len(), 3);
        assert_eq!(got[0].payload, b"a");
        assert_eq!(got[2].payload, b"c");
        let mid = read_entries_async(&bookies, &meta, 1, 8).await.unwrap();
        assert_eq!(mid.len(), 2);
        assert_eq!(mid[0].entry_id, 1);
        let empty = read_entries_async(&bookies, &meta, 3, 4).await.unwrap();
        assert!(empty.is_empty());
    }

    #[tokio::test]
    async fn read_entries_async_merges_striped_replicas() {
        let cluster = Cluster::new(5);
        let bookies = cluster.map_arc();
        let metas = MemoryMetaStore::new();
        let meta = create_open_ledger(
            &metas,
            &bookies,
            11,
            quorum(5, 3, 2),
            cluster.ids.clone(),
            KEY,
        )
        .unwrap();
        for i in 0..6u64 {
            let payload = format!("e{i}");
            append_entry_async(&bookies, &meta, i, i as i64 - 1, payload.as_bytes())
                .await
                .unwrap();
        }
        // Qa returns before Qw tails finish; wait until every striped replica settled.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            let got = read_entries_async(&bookies, &meta, 0, 8).await.unwrap();
            if got.len() == 6 {
                assert_eq!(got[5].payload, b"e5");
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "striped range read did not see 6 entries: {}",
                got.len()
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    /// Same Qa early-return contract for [`append_entry_async`] on a Tokio runtime.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn append_entry_async_returns_at_qa_before_slow_qw_tail() {
        use std::sync::atomic::AtomicUsize;
        use std::time::{Duration, Instant};

        #[derive(Default)]
        struct GateBookie {
            inner: MemoryBookie,
            delay_ms: AtomicUsize,
        }

        impl Bookie for GateBookie {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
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
                let d = self.delay_ms.load(std::sync::atomic::Ordering::Relaxed);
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
            fn read_entry(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
                self.inner.read_entry(ledger_id, entry_id)
            }
            fn read_entries(
                &self,
                ledger_id: LedgerId,
                from_entry_id: EntryId,
                max: usize,
            ) -> Result<Vec<Entry>> {
                self.inner.read_entries(ledger_id, from_entry_id, max)
            }
            fn list_entries(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>> {
                self.inner.list_entries(ledger_id)
            }
            fn fence_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
                self.inner.fence_ledger(ledger_id, master_key)
            }
            fn set_explicit_lac(
                &self,
                ledger_id: LedgerId,
                lac: i64,
                master_key: &[u8],
            ) -> Result<()> {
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
        let bookies: HashMap<BookieId, Arc<dyn Bookie>> = HashMap::from([
            ("b0".into(), Arc::new(MemoryBookie::new()) as Arc<dyn Bookie>),
            ("b1".into(), Arc::new(MemoryBookie::new()) as Arc<dyn Bookie>),
            ("b2".into(), slow as Arc<dyn Bookie>),
        ]);
        let metas = MemoryMetaStore::new();
        let meta = create_open_ledger(
            &metas,
            &bookies,
            2,
            quorum(3, 3, 2),
            ids,
            KEY,
        )
        .unwrap();
        let t0 = Instant::now();
        append_entry_async(&bookies, &meta, 0, -1, b"x")
            .await
            .unwrap();
        assert!(
            t0.elapsed() < Duration::from_millis(80),
            "append_entry_async waited for slow Qw tail: {:?}",
            t0.elapsed()
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    /// BK #2614: coverage can leave a bookie unfenced; recover must fence it before read.
    #[test]
    fn recovery_reads_fence_uncovered_bookies() {
        let cluster = Cluster::new(3);
        let bookies = cluster.map_arc();
        let metas = MemoryMetaStore::new();
        let meta = create_open_ledger(
            &metas,
            &bookies,
            1,
            quorum(3, 3, 2),
            cluster.ids.clone(),
            KEY,
        )
        .unwrap();
        append_entry(&bookies, &meta, 0, -1, b"a").unwrap();
        cluster.bookies[0].fence_ledger(1, KEY).unwrap();
        cluster.bookies[1].fence_ledger(1, KEY).unwrap();
        assert!(!cluster.bookies[2].is_fenced(1).unwrap());
        assert_eq!(recover_ledger(&metas, &bookies, 1).unwrap(), 0);
        assert!(cluster.bookies[2].is_fenced(1).unwrap());
        assert!(matches!(
            cluster.bookies[2].add_entry(1, 1, 0, b"late", KEY),
            Err(Error::Fenced(1))
        ));
    }
}
