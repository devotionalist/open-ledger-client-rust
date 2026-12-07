//! Client and in-memory bookie errors.

use std::fmt;

/// Result alias.
pub type Result<T> = std::result::Result<T, Error>;

/// Failures from metadata, quorum operations, or a bookie call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// Ledger already exists.
    AlreadyExists(u64),
    /// Ledger not found.
    NotFound(u64),
    /// This bookie does not store that entry.
    NoSuchEntry {
        /// Ledger id.
        ledger_id: u64,
        /// Missing entry id.
        entry_id: u64,
    },
    /// Same entry id stored with a different payload.
    Conflict {
        /// Ledger id.
        ledger_id: u64,
        /// Entry id.
        entry_id: u64,
    },
    /// Ledger is fenced.
    Fenced(u64),
    /// Master key does not match.
    Unauthorized(u64),
    /// Metadata compare-and-swap lost the race.
    VersionConflict(u64),
    /// Metadata update was rejected.
    MetaConflict(String),
    /// Quorum coverage or ack quorum was not reached.
    NotEnoughBookies,
    /// Invalid quorum, ensemble, key, or entry argument.
    InvalidArgument(String),
    /// Bookie RPC / transport failure without a structured [`BookieError`](crate::pb::BookieError).
    Internal(String),
}

impl Error {
    /// Stable kind tag for traffic / fault scripts (mirrors Go `KindOf`).
    pub fn kind(&self) -> ErrorKind {
        match self {
            Error::AlreadyExists(_) => ErrorKind::AlreadyExists,
            Error::NotFound(_) => ErrorKind::NotFound,
            Error::NoSuchEntry { .. } => ErrorKind::NoSuchEntry,
            Error::Conflict { .. } => ErrorKind::Conflict,
            Error::Fenced(_) => ErrorKind::Fenced,
            Error::Unauthorized(_) => ErrorKind::Unauthorized,
            Error::VersionConflict(_) => ErrorKind::VersionConflict,
            Error::MetaConflict(_) => ErrorKind::MetaConflict,
            Error::NotEnoughBookies => ErrorKind::NotEnoughBookies,
            Error::InvalidArgument(_) => ErrorKind::InvalidArgument,
            Error::Internal(_) => ErrorKind::Internal,
        }
    }
}

/// Discriminant for [`Error`] without payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// [`Error::AlreadyExists`].
    AlreadyExists,
    /// [`Error::NotFound`].
    NotFound,
    /// [`Error::NoSuchEntry`].
    NoSuchEntry,
    /// [`Error::Conflict`].
    Conflict,
    /// [`Error::Fenced`].
    Fenced,
    /// [`Error::Unauthorized`].
    Unauthorized,
    /// [`Error::VersionConflict`].
    VersionConflict,
    /// [`Error::MetaConflict`].
    MetaConflict,
    /// [`Error::NotEnoughBookies`].
    NotEnoughBookies,
    /// [`Error::InvalidArgument`].
    InvalidArgument,
    /// [`Error::Internal`].
    Internal,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::AlreadyExists(id) => write!(f, "ledger {id} already exists"),
            Error::NotFound(id) => write!(f, "ledger {id} not found"),
            Error::NoSuchEntry {
                ledger_id,
                entry_id,
            } => write!(f, "ledger {ledger_id} entry {entry_id} not on this bookie"),
            Error::Conflict {
                ledger_id,
                entry_id,
            } => write!(f, "ledger {ledger_id} entry {entry_id} payload conflict"),
            Error::Fenced(id) => write!(f, "ledger {id} is fenced"),
            Error::Unauthorized(id) => write!(f, "ledger {id} master key mismatch"),
            Error::VersionConflict(id) => write!(f, "ledger {id} metadata version conflict"),
            Error::MetaConflict(msg) => write!(f, "metadata conflict: {msg}"),
            Error::NotEnoughBookies => write!(f, "not enough bookies for quorum"),
            Error::InvalidArgument(msg) => write!(f, "invalid argument: {msg}"),
            Error::Internal(msg) => write!(f, "internal: {msg}"),
        }
    }
}

impl std::error::Error for Error {}
