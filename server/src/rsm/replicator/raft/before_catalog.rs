//! Sub-cluster 0 while its cluster has no catalog yet.
//!
//! A cluster becomes one of sub-clusters by one restart of each node, with
//! `QUEEN_SUB_CLUSTER=0`. The catalog is founded by the last one: a founder
//! needs every member's answer. Until then the nodes that have restarted have
//! no catalog to ask, and until 2026-12-29 they refused every call: for 3 min
//! 13 s on a cluster of three, the last 47 s of them on all three nodes, as the
//! third was the one restarting.
//!
//! There is nothing to ask for, though: a cluster without a catalog has one
//! sub-cluster, this one. So such a node serves as it did before its restart,
//! from when it learns that no catalog exists until it has read the one that is
//! founded. No other sub-cluster can exist in between:
//!
//! - It learns it when no member holds a catalog and one says that it is not a
//!   node of sub-clusters ([`super::shared_port::says_plain`]). That one never
//!   answered a founder, and a node of sub-clusters stays one: there was no
//!   catalog before. A node that is only starting does not say so. One that
//!   lost its copy of the catalog with the power, among others that start with
//!   it, still refuses until the catalog has answered (Jepsen
//!   `mv-streams-lz-kill`).
//! - It reports to the catalog, which lists it, only once it has read it
//!   (`GroupRouter::spawn_reporter`), and the catalog lists no other
//!   sub-cluster before all of its members (`RaftFacade::report_in`).
//!
//! It serves meanwhile also when it cannot reach the catalog. The founder has
//! just restarted, often at a new address, which the others find only seconds
//! later.
//!
//! A node that restarts while it does not reach all the others, and none that
//! has not restarted, cannot tell: it refuses, and goes on asking
//! ([`super::ask_on`]). When it is the last to restart, it founds the catalog
//! once all of them answer, and lists the sub-cluster there at its first
//! report. Any other does not report before it has read the catalog either. A node that has reported is
//! listed, and must not learn after that from an answer given before the
//! catalog was founded.

use std::sync::atomic::{AtomicU8, Ordering};

/// The node goes by the catalog.
const CATALOG: u8 = 0;
/// No member told the node whether there is one.
const UNKNOWN: u8 = 1;
/// There is none.
const NONE_YET: u8 = 2;

/// What a member of the catalog's group that started without it knows of it.
#[derive(Debug, Default)]
pub struct BeforeCatalog(AtomicU8);

impl BeforeCatalog {
    /// No catalog existed, and this node has not read one since. Read for
    /// nearly every request.
    pub(crate) fn none_yet(&self) -> bool {
        self.0.load(Ordering::Acquire) == NONE_YET
    }

    /// Whether this node reads the catalog before it reports to it.
    pub(crate) fn reads_first(&self) -> bool {
        self.0.load(Ordering::Acquire) != CATALOG
    }

    /// No member said whether there is a catalog.
    pub(super) fn waits(&self) {
        self.0.store(UNKNOWN, Ordering::Release);
    }

    pub(super) fn is_waiting(&self) -> bool {
        self.0.load(Ordering::Acquire) == UNKNOWN
    }

    /// No catalog exists: a member said so. Nothing changes for a node that has
    /// read one meanwhile.
    pub(super) fn learned(&self) -> bool {
        let to = self
            .0
            .compare_exchange(UNKNOWN, NONE_YET, Ordering::AcqRel, Ordering::Acquire);
        to.is_ok()
    }

    /// This node has read the catalog, or founded it.
    pub(crate) fn ended(&self) {
        self.0.store(CATALOG, Ordering::Release);
    }
}

/// Two configurations are the same when they share it ([`super::ClusterConfig`]).
impl PartialEq for BeforeCatalog {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}

impl Eq for BeforeCatalog {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_answer_that_comes_after_the_catalog_was_read_changes_nothing() {
        let b = BeforeCatalog::default();
        assert!(!b.learned() && !b.none_yet() && !b.reads_first());
        b.waits();
        assert!(!b.none_yet() && b.reads_first());
        assert!(b.learned() && b.none_yet() && b.reads_first());
        b.waits();
        b.ended();
        assert!(!b.learned() && !b.none_yet() && !b.reads_first());
    }
}
