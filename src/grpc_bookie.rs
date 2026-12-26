//! gRPC [`Bookie`](crate::Bookie) / [`BookieAsync`](crate::BookieAsync) for openledgerd.
//!
//! One [`GrpcBookie`] owns one HTTP/2 [`Channel`]. Pipeline / traffic many in-flight
//! RPCs multiplex on that connection — dial once per bookie address and reuse.
//!
//! Hot-path RPCs (`add_entry_await` and friends) **await** tonic on the **caller’s**
//! Tokio runtime (broker). A small process-wide [`shared_rt`] exists only for sync
//! [`Bookie`] / dial-from-non-Tokio edges — not as the produce concurrency vehicle.

use std::any::Any as StdAny;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use prost::Message;
use prost_types::Any;
use tokio::runtime::{Handle, Runtime};
use tonic::transport::Channel;
use tonic::{Code, Request, Status};

use crate::bookie::Bookie;
use crate::bookie_async::{
    BoolDone, BookieAsync, Done, EntriesDone, EntryDone, IDsDone, Int64Done,
};
use crate::error::{Error, Result};
use crate::types::{Entry, EntryId, LedgerId};

/// Generated Bookie gRPC types (docs omitted).
#[allow(missing_docs)]
pub mod pb {
    tonic::include_proto!("openledger.bookie.v1");
}

use pb::bookie_client::BookieClient;
use pb::bookie_error::Kind as ErrKind;
use pb::*;

/// Wire shape of `google.rpc.Status` (grpc-status-details-bin).
#[derive(Clone, PartialEq, Message)]
struct GoogleRpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<Any>,
}

const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_KEEPALIVE: Duration = Duration::from_secs(30);
const DEFAULT_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_WINDOW: u32 = 1 << 20;
/// Decode/encode ceiling for Bookie RPCs. Tonic defaults to 4 MiB, which rejects
/// a `ReadEntries` window at the dispatcher prefetch byte cap (5 MiB) plus
/// protobuf overhead, and rejects large packed BatchSend entries.
const MAX_GRPC_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

/// Build a Bookie client with a message-size ceiling above the default 4 MiB.
///
/// Steps: wrap the channel → raise decode and encode limits so range reads and
/// large entries are not rejected as oversized frames.
fn bookie_client(ch: Channel) -> BookieClient<Channel> {
    BookieClient::new(ch)
        .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES)
}

/// Dial knobs for [`dial_bookie_with_options`]. Zero values use defaults.
#[derive(Debug, Clone, Default)]
pub struct DialOptions {
    /// Per-RPC / connect timeout (default 10s).
    pub rpc_timeout: Option<Duration>,
}

/// Process-wide Tokio runtime for sync [`Bookie`] / dial outside an existing runtime.
///
/// Steps:
/// 1. Build a multi-thread runtime once (`ol-grpc-bookie` workers).
/// 2. Size like a normal async runtime (`available_parallelism`), not inflated for
///    pipe-pool flood — produce concurrency is Tokio tasks on the broker runtime.
/// 3. Callers take [`Runtime::handle`] clones; the `Runtime` stays in the
///    `OnceLock` for the process lifetime.
///
/// Sync dial / `Handle::block_on` must not run on an already-entered Tokio worker
/// (nested runtime panic). Prefer [`GrpcBookie::add_entry_await`] on the caller runtime.
fn shared_rt() -> &'static Runtime {
    static RT: OnceLock<Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        // ≤ 1×CPU workers + ≤ 2×CPU blocking; never inflate for sync-bridge flood.
        let cpus = crate::blocking_pool::cpu_count();
        let workers = cpus.max(1);
        let blocking = crate::blocking_pool::max_os_workers();
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .max_blocking_threads(blocking)
            .thread_name("ol-grpc-bookie")
            .enable_all()
            .build()
            .expect("grpc bookie shared runtime")
    })
}

struct GrpcBookieInner {
    handle: Handle,
    addr: String,
    channel: Mutex<Channel>,
    timeout: Duration,
}

/// Blocking + Callback client for one openledgerd Bookie service.
#[derive(Clone)]
pub struct GrpcBookie {
    inner: Arc<GrpcBookieInner>,
}

impl GrpcBookie {
    /// Dial `host:port` (or `http://…`) with default HTTP/2 window / keepalive.
    pub fn dial(addr: impl Into<String>) -> Result<Self> {
        Self::dial_with_options(addr, DialOptions::default())
    }

    /// Dial with overrides against the process-wide shared runtime.
    ///
    /// Steps:
    /// 1. Normalize address; resolve RPC timeout.
    /// 2. `Handle::block_on(connect_channel)` on the shared runtime.
    /// 3. Store the multiplexed HTTP/2 channel behind `Mutex`.
    ///
    /// Must not run on an already-entered Tokio worker — callers dial from a
    /// dedicated OS thread or non-async context.
    pub fn dial_with_options(addr: impl Into<String>, opts: DialOptions) -> Result<Self> {
        let addr = normalize_addr(addr.into());
        let timeout = opts.rpc_timeout.unwrap_or(DEFAULT_RPC_TIMEOUT);
        let handle = shared_rt().handle().clone();
        let channel = handle.block_on(connect_channel(&addr, timeout))?;
        Ok(Self {
            inner: Arc::new(GrpcBookieInner {
                handle,
                addr,
                channel: Mutex::new(channel),
                timeout,
            }),
        })
    }

    /// Bookie address this client was dialed against.
    pub fn addr(&self) -> &str {
        &self.inner.addr
    }

    /// Clone the multiplexed channel (brief std mutex; never held across await).
    fn channel_clone(&self) -> Channel {
        self.inner
            .channel
            .lock()
            .expect("grpc bookie channel")
            .clone()
    }

    /// Replace the cached channel after a transport failure (brief std mutex).
    fn store_channel(&self, ch: Channel) {
        *self.inner.channel.lock().expect("grpc bookie channel") = ch;
    }

    /// Await tonic `AddEntry` on the **caller’s** runtime (no `block_on`).
    ///
    /// Steps:
    /// 1. Clone the cached HTTP/2 channel and issue `AddEntry`.
    /// 2. Materialize prost `Vec` from shared [`Bytes`] once per attempt (refcount
    ///    clones across replicas / reconnect stay cheap until this boundary).
    /// 3. On transport failure, reconnect with [`connect_channel`], store, retry once.
    /// 4. Map gRPC / BookieError status to [`Error`].
    ///
    /// Prefer this over sync [`Bookie::add_entry`] on the produce hot path.
    pub async fn add_entry_await(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: Bytes,
        master_key: Bytes,
    ) -> Result<()> {
        self.rpc_await(|mut c| {
            let req = Request::new(AddEntryRequest {
                ledger_id,
                entry_id,
                lac,
                payload: payload.to_vec(),
                master_key: master_key.to_vec(),
            });
            async move { c.add_entry(req).await.map(|_| ()) }
        })
        .await
    }

    /// Await tonic `RecoveryAddEntry` on the caller’s runtime.
    pub async fn recovery_add_entry_await(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: Bytes,
        master_key: Bytes,
    ) -> Result<()> {
        self.rpc_await(|mut c| {
            let req = Request::new(RecoveryAddEntryRequest {
                ledger_id,
                entry_id,
                lac,
                payload: payload.to_vec(),
                master_key: master_key.to_vec(),
            });
            async move { c.recovery_add_entry(req).await.map(|_| ()) }
        })
        .await
    }

    /// Await tonic `ReadEntry` on the caller’s runtime.
    pub async fn read_entry_await(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
        let resp = self
            .rpc_await(|mut c| {
                let req = Request::new(ReadEntryRequest {
                    ledger_id,
                    entry_id,
                });
                async move { c.read_entry(req).await }
            })
            .await?;
        let e = resp
            .into_inner()
            .entry
            .ok_or_else(|| Error::Internal("empty ReadEntryResponse".into()))?;
        Ok(entry_from_pb(e))
    }

    /// Await tonic `ReadEntries` on the caller’s runtime.
    ///
    /// Steps:
    /// 1. Clone the cached HTTP/2 channel and issue `ReadEntries` from `from_entry_id`.
    /// 2. Cap `max` at `u32::MAX` for the protobuf field.
    /// 3. Map each returned protobuf entry; skip gaps that this replica does not hold.
    ///
    /// Prefer this over sync [`Bookie::read_entries`] on the consume hot path.
    pub async fn read_entries_await(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: usize,
    ) -> Result<Vec<Entry>> {
        let max = u32::try_from(max).unwrap_or(u32::MAX);
        let resp = self
            .rpc_await(|mut c| {
                let req = Request::new(ReadEntriesRequest {
                    ledger_id,
                    from_entry_id,
                    max,
                });
                async move { c.read_entries(req).await }
            })
            .await?;
        Ok(resp
            .into_inner()
            .entries
            .into_iter()
            .map(entry_from_pb)
            .collect())
    }

    /// Run one unary RPC with one reconnect retry on transport errors.
    ///
    /// `make` builds a future from a fresh [`BookieClient`] (channel clone). The
    /// future is awaited on the caller runtime — never via [`Handle::block_on`].
    async fn rpc_await<T, Fut, F>(&self, mut make: F) -> Result<T>
    where
        F: FnMut(BookieClient<Channel>) -> Fut,
        Fut: std::future::Future<Output = std::result::Result<T, Status>>,
    {
        match make(bookie_client(self.channel_clone())).await {
            Ok(v) => return Ok(v),
            Err(status) if is_transport_err(&status) => {}
            Err(status) => return Err(map_status(status)),
        }
        let ch = connect_channel(&self.inner.addr, self.inner.timeout).await?;
        self.store_channel(ch.clone());
        make(bookie_client(ch))
            .await
            .map_err(map_status)
    }

    /// Sync RPC helper: `block_on` the async op on the shared handle (non-Tokio edges).
    fn call<T>(
        &self,
        mut op: impl FnMut(&mut BookieClient<Channel>) -> std::result::Result<T, Status>,
    ) -> Result<T> {
        let cached = self.channel_clone();
        match op(&mut bookie_client(cached)) {
            Ok(v) => return Ok(v),
            Err(status) if is_transport_err(&status) => {}
            Err(status) => return Err(map_status(status)),
        }
        let ch = self
            .inner
            .handle
            .block_on(connect_channel(&self.inner.addr, self.inner.timeout))?;
        self.store_channel(ch.clone());
        op(&mut bookie_client(ch)).map_err(map_status)
    }

    /// Run sync bookie work on the shared runtime's **blocking** pool (≤ `2×CPU`).
    ///
    /// Avoids unbounded `thread::spawn` per callback (BookieAsync cold path).
    fn spawn_done(&self, done: Done, work: impl FnOnce() -> Result<()> + Send + 'static) {
        self.inner.handle.spawn_blocking(move || {
            done(work());
        });
    }
}

/// Dial openledgerd (Go `DialBookie` equivalent).
pub fn dial_bookie(addr: impl Into<String>) -> Result<GrpcBookie> {
    GrpcBookie::dial(addr)
}

/// Dial with overrides (Go `DialBookieWithOptions`).
pub fn dial_bookie_with_options(addr: impl Into<String>, opts: DialOptions) -> Result<GrpcBookie> {
    GrpcBookie::dial_with_options(addr, opts)
}

impl Bookie for GrpcBookie {
    fn as_any(&self) -> &dyn StdAny {
        self
    }

    fn create_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        let master_key = master_key.to_vec();
        self.call(|c| {
            self.inner.handle.block_on(c.create_ledger(Request::new(CreateLedgerRequest {
                ledger_id,
                master_key: master_key.clone(),
            })))
        })
        .map(|_| ())
    }

    fn add_entry(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: &[u8],
        master_key: &[u8],
    ) -> Result<()> {
        let payload = payload.to_vec();
        let master_key = master_key.to_vec();
        self.call(|c| {
            self.inner.handle.block_on(c.add_entry(Request::new(AddEntryRequest {
                ledger_id,
                entry_id,
                lac,
                payload: payload.clone(),
                master_key: master_key.clone(),
            })))
        })
        .map(|_| ())
    }

    fn recovery_add_entry(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: &[u8],
        master_key: &[u8],
    ) -> Result<()> {
        let payload = payload.to_vec();
        let master_key = master_key.to_vec();
        self.call(|c| {
            self.inner
                .handle
                .block_on(c.recovery_add_entry(Request::new(RecoveryAddEntryRequest {
                    ledger_id,
                    entry_id,
                    lac,
                    payload: payload.clone(),
                    master_key: master_key.clone(),
                })))
        })
        .map(|_| ())
    }

    fn read_entry(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
        let resp = self.call(|c| {
            self.inner.handle.block_on(c.read_entry(Request::new(ReadEntryRequest {
                ledger_id,
                entry_id,
            })))
        })?;
        let e = resp
            .into_inner()
            .entry
            .ok_or_else(|| Error::Internal("empty ReadEntryResponse".into()))?;
        Ok(entry_from_pb(e))
    }

    fn read_entries(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: usize,
    ) -> Result<Vec<Entry>> {
        let max = u32::try_from(max).unwrap_or(u32::MAX);
        let resp = self.call(|c| {
            self.inner
                .handle
                .block_on(c.read_entries(Request::new(ReadEntriesRequest {
                    ledger_id,
                    from_entry_id,
                    max,
                })))
        })?;
        Ok(resp
            .into_inner()
            .entries
            .into_iter()
            .map(entry_from_pb)
            .collect())
    }

    fn list_entries(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>> {
        let resp = self.call(|c| {
            self.inner
                .handle
                .block_on(c.list_entries(Request::new(ListEntriesRequest { ledger_id })))
        })?;
        Ok(resp.into_inner().entry_ids)
    }

    fn fence_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        let master_key = master_key.to_vec();
        self.call(|c| {
            self.inner.handle.block_on(c.fence_ledger(Request::new(FenceLedgerRequest {
                ledger_id,
                master_key: master_key.clone(),
            })))
        })
        .map(|_| ())
    }

    fn set_explicit_lac(&self, ledger_id: LedgerId, lac: i64, master_key: &[u8]) -> Result<()> {
        let master_key = master_key.to_vec();
        self.call(|c| {
            self.inner
                .handle
                .block_on(c.set_explicit_lac(Request::new(SetExplicitLacRequest {
                    ledger_id,
                    lac,
                    master_key: master_key.clone(),
                })))
        })
        .map(|_| ())
    }

    fn read_last_confirmed(&self, ledger_id: LedgerId) -> Result<i64> {
        let resp = self.call(|c| {
            self.inner
                .handle
                .block_on(c.read_last_confirmed(Request::new(ReadLastConfirmedRequest {
                    ledger_id,
                })))
        })?;
        Ok(resp.into_inner().lac)
    }

    fn last_entry_id(&self, ledger_id: LedgerId) -> Result<i64> {
        let resp = self.call(|c| {
            self.inner
                .handle
                .block_on(c.last_entry_id(Request::new(LastEntryIdRequest { ledger_id })))
        })?;
        Ok(resp.into_inner().entry_id)
    }

    fn is_fenced(&self, ledger_id: LedgerId) -> Result<bool> {
        let resp = self.call(|c| {
            self.inner
                .handle
                .block_on(c.is_fenced(Request::new(IsFencedRequest { ledger_id })))
        })?;
        Ok(resp.into_inner().fenced)
    }

    fn delete_ledger(&self, ledger_id: LedgerId) -> Result<()> {
        self.call(|c| {
            self.inner
                .handle
                .block_on(c.delete_ledger(Request::new(DeleteLedgerRequest { ledger_id })))
        })
        .map(|_| ())
    }
}

impl BookieAsync for GrpcBookie {
    fn create_ledger_async(&self, ledger_id: LedgerId, master_key: &[u8], done: Done) {
        let this = self.clone();
        let master_key = master_key.to_vec();
        self.spawn_done(done, move || this.create_ledger(ledger_id, &master_key));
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
        let this = self.clone();
        let payload = payload.to_vec();
        let master_key = master_key.to_vec();
        self.spawn_done(done, move || {
            this.add_entry(ledger_id, entry_id, lac, &payload, &master_key)
        });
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
        let this = self.clone();
        let payload = payload.to_vec();
        let master_key = master_key.to_vec();
        self.spawn_done(done, move || {
            this.recovery_add_entry(ledger_id, entry_id, lac, &payload, &master_key)
        });
    }

    fn read_entry_async(&self, ledger_id: LedgerId, entry_id: EntryId, done: EntryDone) {
        let this = self.clone();
        self.inner.handle.spawn_blocking(move || match this.read_entry(ledger_id, entry_id) {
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
        let this = self.clone();
        self.inner.handle.spawn_blocking(move || {
            match this.read_entries(ledger_id, from_entry_id, max) {
                Ok(e) => done(e, Ok(())),
                Err(err) => done(Vec::new(), Err(err)),
            }
        });
    }

    fn list_entries_async(&self, ledger_id: LedgerId, done: IDsDone) {
        let this = self.clone();
        self.inner.handle.spawn_blocking(move || match this.list_entries(ledger_id) {
            Ok(ids) => done(ids, Ok(())),
            Err(err) => done(Vec::new(), Err(err)),
        });
    }

    fn fence_ledger_async(&self, ledger_id: LedgerId, master_key: &[u8], done: Done) {
        let this = self.clone();
        let master_key = master_key.to_vec();
        self.spawn_done(done, move || this.fence_ledger(ledger_id, &master_key));
    }

    fn set_explicit_lac_async(&self, ledger_id: LedgerId, lac: i64, master_key: &[u8], done: Done) {
        let this = self.clone();
        let master_key = master_key.to_vec();
        self.spawn_done(done, move || {
            this.set_explicit_lac(ledger_id, lac, &master_key)
        });
    }

    fn read_last_confirmed_async(&self, ledger_id: LedgerId, done: Int64Done) {
        let this = self.clone();
        self.inner
            .handle
            .spawn_blocking(move || match this.read_last_confirmed(ledger_id) {
                Ok(v) => done(v, Ok(())),
                Err(err) => done(0, Err(err)),
            });
    }

    fn last_entry_id_async(&self, ledger_id: LedgerId, done: Int64Done) {
        let this = self.clone();
        self.inner
            .handle
            .spawn_blocking(move || match this.last_entry_id(ledger_id) {
                Ok(v) => done(v, Ok(())),
                Err(err) => done(0, Err(err)),
            });
    }

    fn is_fenced_async(&self, ledger_id: LedgerId, done: BoolDone) {
        let this = self.clone();
        self.inner
            .handle
            .spawn_blocking(move || match this.is_fenced(ledger_id) {
                Ok(v) => done(v, Ok(())),
                Err(err) => done(false, Err(err)),
            });
    }

    fn delete_ledger_async(&self, ledger_id: LedgerId, done: Done) {
        let this = self.clone();
        self.spawn_done(done, move || this.delete_ledger(ledger_id));
    }
}

fn entry_from_pb(e: pb::Entry) -> Entry {
    Entry::new(e.ledger_id, e.entry_id, e.lac, e.payload)
}

fn normalize_addr(addr: String) -> String {
    if addr.starts_with("http://") || addr.starts_with("https://") {
        addr
    } else {
        format!("http://{addr}")
    }
}

async fn connect_channel(addr: &str, timeout: Duration) -> Result<Channel> {
    Channel::from_shared(addr.to_string())
        .map_err(|e| Error::InvalidArgument(format!("bookie addr: {e}")))?
        .timeout(timeout)
        .http2_keep_alive_interval(DEFAULT_KEEPALIVE)
        .keep_alive_timeout(DEFAULT_KEEPALIVE_TIMEOUT)
        .keep_alive_while_idle(true)
        .initial_connection_window_size(DEFAULT_WINDOW)
        .initial_stream_window_size(DEFAULT_WINDOW)
        .connect()
        .await
        .map_err(|e| Error::Internal(format!("dial bookie: {e}")))
}

fn is_transport_err(status: &Status) -> bool {
    matches!(
        status.code(),
        Code::Unavailable | Code::Cancelled | Code::DeadlineExceeded | Code::Unknown
    )
}

fn map_status(status: Status) -> Error {
    if let Ok(rpc) = GoogleRpcStatus::decode(status.details()) {
        for any in rpc.details {
            if any.type_url.ends_with("BookieError") {
                if let Ok(be) = BookieError::decode(any.value.as_slice()) {
                    return map_bookie_error(be, status.message());
                }
            }
        }
    }
    match status.code() {
        Code::AlreadyExists => Error::AlreadyExists(0),
        Code::NotFound => Error::NotFound(0),
        Code::FailedPrecondition if status.message().contains("fenced") => Error::Fenced(0),
        Code::PermissionDenied => Error::Unauthorized(0),
        Code::Aborted if status.message().contains("conflict") => Error::Conflict {
            ledger_id: 0,
            entry_id: 0,
        },
        Code::Unavailable => Error::NotEnoughBookies,
        _ => Error::Internal(format!("bookie rpc: {}", status.message())),
    }
}

fn map_bookie_error(be: BookieError, fallback: &str) -> Error {
    let kind = be.kind();
    let msg = if be.message.is_empty() {
        fallback.to_string()
    } else {
        be.message
    };
    match kind {
        ErrKind::AlreadyExists => Error::AlreadyExists(be.ledger_id),
        ErrKind::NotFound => Error::NotFound(be.ledger_id),
        ErrKind::NoSuchEntry => Error::NoSuchEntry {
            ledger_id: be.ledger_id,
            entry_id: be.entry_id,
        },
        ErrKind::Conflict => Error::Conflict {
            ledger_id: be.ledger_id,
            entry_id: be.entry_id,
        },
        ErrKind::Fenced => Error::Fenced(be.ledger_id),
        ErrKind::Unauthorized => Error::Unauthorized(be.ledger_id),
        ErrKind::VersionConflict => Error::VersionConflict(be.ledger_id),
        ErrKind::MetaConflict => Error::MetaConflict(msg),
        ErrKind::NotEnoughBookies => Error::NotEnoughBookies,
        ErrKind::InvalidArgument => Error::InvalidArgument(msg),
        ErrKind::Internal | ErrKind::Unspecified => Error::Internal(msg),
    }
}
