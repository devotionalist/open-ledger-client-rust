//! Round-robin write sets and fence coverage.

use std::collections::HashSet;

use crate::error::{Error, Result};
use crate::meta::LedgerMeta;
use crate::types::{BookieId, EntryId, Fragment, Quorum};

/// Write quorum for `entry_id`: `Qw` bookies starting at `entry_id % E`.
pub fn write_set(ensemble: &[BookieId], qw: u32, entry_id: EntryId) -> Result<Vec<BookieId>> {
    let ensemble_size = ensemble.len();
    if ensemble_size == 0 || qw == 0 || qw as usize > ensemble_size {
        return Err(Error::InvalidArgument(
            "write set requires 1 <= Qw <= ensemble size".into(),
        ));
    }
    let start = (entry_id as usize) % ensemble_size;
    Ok((0..qw as usize)
        .map(|offset| ensemble[(start + offset) % ensemble_size].clone())
        .collect())
}

/// Fragment that owns `entry_id`.
pub fn fragment_for(meta: &LedgerMeta, entry_id: EntryId) -> Result<&Fragment> {
    if meta.fragments.is_empty() {
        return Err(Error::InvalidArgument("ledger has no fragments".into()));
    }
    if entry_id < meta.fragments[0].first_entry_id {
        return Err(Error::InvalidArgument(
            "entry id precedes first fragment".into(),
        ));
    }
    let mut chosen = &meta.fragments[0];
    for fragment in &meta.fragments {
        if fragment.first_entry_id <= entry_id {
            chosen = fragment;
        } else {
            break;
        }
    }
    Ok(chosen)
}

/// Every write-quorum window contains at least `(Qw - Qa) + 1` fenced bookies.
pub fn write_quorum_covered(
    ensemble: &[BookieId],
    quorum: Quorum,
    fenced: &HashSet<BookieId>,
) -> bool {
    if quorum.validate().is_err() || ensemble.len() != quorum.e as usize {
        return false;
    }
    let need = (quorum.qw - quorum.qa + 1) as usize;
    let ensemble_size = ensemble.len();
    for start in 0..ensemble_size {
        let hits = (0..quorum.qw as usize)
            .filter(|offset| fenced.contains(&ensemble[(start + offset) % ensemble_size]))
            .count();
        if hits < need {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ensemble(n: usize) -> Vec<BookieId> {
        (0..n).map(|i| format!("b{i}")).collect()
    }

    fn names(ids: &[&str]) -> Vec<BookieId> {
        ids.iter().map(|id| (*id).to_string()).collect()
    }

    #[test]
    fn stripes_like_bookkeeper() {
        let nodes = ensemble(5);
        assert_eq!(write_set(&nodes, 3, 0).unwrap(), names(&["b0", "b1", "b2"]));
        assert_eq!(write_set(&nodes, 3, 1).unwrap(), names(&["b1", "b2", "b3"]));
        assert_eq!(write_set(&nodes, 3, 4).unwrap(), names(&["b4", "b0", "b1"]));
    }

    #[test]
    fn fence_coverage() {
        let nodes = ensemble(3);
        let quorum = Quorum { e: 3, qw: 3, qa: 2 };
        let two = HashSet::from(["b0".to_string(), "b1".to_string()]);
        let one = HashSet::from(["b0".to_string()]);
        assert!(write_quorum_covered(&nodes, quorum, &two));
        assert!(!write_quorum_covered(&nodes, quorum, &one));
        assert!(write_quorum_covered(
            &nodes,
            Quorum { e: 3, qw: 3, qa: 3 },
            &one
        ));
    }
}
