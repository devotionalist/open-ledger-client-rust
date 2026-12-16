//! Bookie registry view for ensemble selection (open-ledger Metadata).
//!
//! Production SoT is ephemeral Oxia keys `/open-ledger/bookies/{id}`. This
//! module defines the wire payload + [`BookieRegistry`] trait so brokers and
//! tools can list Writable candidates without depending on open-ledger-oxia.
//!
//! Implementations live outside this crate (e.g. open-message `om-ol` Oxia
//! adapter). [`MemoryBookieRegistry`] is for tests.

use crate::{Error, Result};

/// Registry key / JSON field constants (aligned with open-ledger `keys` + AR).
pub mod keys {
    /// Inclusive start of ephemeral bookie registrations.
    pub const BOOKIES_PREFIX: &str = "/open-ledger/bookies/";
    /// Exclusive end of the bookie key range.
    pub const BOOKIES_PREFIX_END: &str = "/open-ledger/bookies/~";
}

/// Bookie registration `state` values.
pub mod state {
    /// Accepts new ledger creates / fragment placement.
    pub const WRITABLE: &str = "Writable";
    /// Alive for reads / repair; excluded from new ensembles.
    pub const READONLY: &str = "Readonly";
}

/// JSON field names in registry payloads.
pub mod fields {
    /// Bookie id field.
    pub const BOOKIE_ID: &str = "bookie_id";
    /// gRPC address field.
    pub const ADDRESS: &str = "address";
    /// Writable / Readonly field.
    pub const STATE: &str = "state";
    /// Free bytes on data volume.
    pub const DISK_FREE_BYTES: &str = "disk_free_bytes";
    /// Total bytes on data volume.
    pub const DISK_TOTAL_BYTES: &str = "disk_total_bytes";
    /// Isolation group tags.
    pub const ISOLATION_GROUPS: &str = "isolation_groups";
}

/// Bookie registration payload (same shape as open-ledger-oxia `BookieInfo`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BookieInfo {
    /// Bookie id (pod name / `--bookie-id`).
    pub bookie_id: String,
    /// Reachable gRPC `host:port`.
    pub address: String,
    /// [`state::WRITABLE`] or [`state::READONLY`].
    pub state: String,
    /// Free bytes on the data volume (best-effort).
    pub disk_free_bytes: Option<u64>,
    /// Total bytes on the data volume (best-effort).
    pub disk_total_bytes: Option<u64>,
    /// Isolation groups; empty = all groups.
    pub isolation_groups: Vec<String>,
}

impl BookieInfo {
    /// Writable registration with no disk / isolation tags.
    pub fn new(bookie_id: impl Into<String>, address: impl Into<String>) -> Self {
        Self {
            bookie_id: bookie_id.into(),
            address: address.into(),
            state: state::WRITABLE.to_string(),
            disk_free_bytes: None,
            disk_total_bytes: None,
            isolation_groups: Vec::new(),
        }
    }

    /// Whether Create / new fragment selection may use this bookie.
    pub fn is_writable(&self) -> bool {
        self.state == state::WRITABLE
    }

    /// Used disk fraction when both watermark fields are present.
    pub fn disk_used_ratio(&self) -> Option<f64> {
        let free = self.disk_free_bytes?;
        let total = self.disk_total_bytes?;
        if total == 0 {
            return None;
        }
        Some(1.0 - (free as f64 / total as f64))
    }

    /// Isolation match: empty tags = all groups; see open-message design/07.
    pub fn matches_isolation(&self, preferred: Option<&str>) -> bool {
        let Some(want) = preferred.map(str::trim).filter(|s| !s.is_empty()) else {
            return true;
        };
        self.isolation_groups.is_empty()
            || self.isolation_groups.iter().any(|g| g == want)
    }
}

/// Read-only view of the OL bookie registry for ensemble selection.
pub trait BookieRegistry: Send + Sync {
    /// Snapshot all registered bookies (any state).
    fn list_alive(&self) -> Result<Vec<BookieInfo>>;

    /// Writable bookies matching optional isolation preference.
    ///
    /// Default: filter [`list_alive`].
    fn list_writable(&self, isolation: Option<&str>) -> Result<Vec<BookieInfo>> {
        Ok(self
            .list_alive()?
            .into_iter()
            .filter(|b| b.is_writable() && b.matches_isolation(isolation))
            .collect())
    }
}

/// In-memory registry for unit tests.
#[derive(Default)]
pub struct MemoryBookieRegistry {
    rows: std::sync::Mutex<Vec<BookieInfo>>,
}

impl MemoryBookieRegistry {
    /// Empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Replace contents.
    pub fn set(&self, rows: Vec<BookieInfo>) {
        *self.rows.lock().expect("registry lock") = rows;
    }
}

impl BookieRegistry for MemoryBookieRegistry {
    fn list_alive(&self) -> Result<Vec<BookieInfo>> {
        Ok(self.rows.lock().expect("registry lock").clone())
    }
}

/// Parse one registry JSON value using [`fields`] constants.
pub fn parse_bookie_info_json(raw: &[u8]) -> Result<BookieInfo> {
    let v: serde_json::Value =
        serde_json::from_slice(raw).map_err(|e| Error::Internal(e.to_string()))?;
    let id = v
        .get(fields::BOOKIE_ID)
        .and_then(|x| x.as_str())
        .unwrap_or("")
        .to_string();
    let address = v
        .get(fields::ADDRESS)
        .and_then(|x| x.as_str())
        .unwrap_or("")
        .to_string();
    if id.is_empty() || address.is_empty() {
        return Err(Error::Internal("empty bookie_id/address".into()));
    }
    let state = v
        .get(fields::STATE)
        .and_then(|x| x.as_str())
        .unwrap_or(state::WRITABLE)
        .to_string();
    let disk_free_bytes = v.get(fields::DISK_FREE_BYTES).and_then(|x| x.as_u64());
    let disk_total_bytes = v.get(fields::DISK_TOTAL_BYTES).and_then(|x| x.as_u64());
    let isolation_groups = v
        .get(fields::ISOLATION_GROUPS)
        .and_then(|x| x.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|e| e.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    Ok(BookieInfo {
        bookie_id: id,
        address,
        state,
        disk_free_bytes,
        disk_total_bytes,
        isolation_groups,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn list_writable_filters() {
        let reg = MemoryBookieRegistry::new();
        let mut a = BookieInfo::new("a", "a:1");
        a.isolation_groups = vec!["g1".into()];
        let mut b = BookieInfo::new("b", "b:1");
        b.state = state::READONLY.into();
        reg.set(vec![a, b, BookieInfo::new("c", "c:1")]);
        let w = reg.list_writable(Some("g1")).unwrap();
        assert_eq!(w.len(), 2); // a (g1) + c (empty tags = all)
        assert!(w.iter().any(|x| x.bookie_id == "a"));
        assert!(w.iter().any(|x| x.bookie_id == "c"));
    }
}
