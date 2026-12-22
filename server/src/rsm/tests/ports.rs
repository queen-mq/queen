//! The ports of the tests' nodes.
//!
//! A node is told its peers' ports before any of them listens, so a test picks
//! the ports first and its nodes bind them later: one after the other, seconds
//! later on a busy machine, and again after a restart. A port the system hands
//! out itself (to a bind of port 0, to the near end of a connection) can go to
//! another socket in between, and the node stops with "Address already in use"
//! (two of three CI runs, 2026-12-21 and 22). The ports here lie below the
//! system's range: only a bind that names one takes it. The calls of a process
//! walk them in turn, and a whole run takes a few hundred of the 4095, so no
//! two tests get the same one.

use std::sync::atomic::{AtomicU64, Ordering};

/// Below every system's own range: that starts at 32768 on Linux, at 49152 on
/// macOS.
const FIRST: u64 = 20_000;
/// As many as the catalog group's number, so that a node's address for that
/// group (its port plus the number), which no test binds, is never the port of
/// another test's node.
const SPAN: u64 = crate::namespaces::CATALOG_GROUP as u64;

/// `n` free ports, for nodes that listen on one each.
pub(crate) fn free_ports(n: usize) -> Vec<u16> {
    free_port_runs(n, 1)
}

/// `n` free ports with the `groups - 1` after each free as well: raft group `g`
/// of a node listens on the node's port plus `g`.
pub(crate) fn free_port_runs(n: usize, groups: usize) -> Vec<u16> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let groups = groups as u64;
    // Two test binaries that run at once start at different ports.
    let start = std::process::id() as u64 * 7919;
    let mut ports = Vec::new();
    while ports.len() < n {
        let at = (start + NEXT.fetch_add(groups, Ordering::Relaxed)) % SPAN;
        // Free now: something else on this machine may listen there.
        let free = |p: u64| std::net::TcpListener::bind(("127.0.0.1", p as u16)).is_ok();
        if at + groups <= SPAN && (0..groups).all(|g| free(FIRST + at + g)) {
            ports.push((FIRST + at) as u16);
        }
    }
    ports
}

#[test]
fn the_system_and_the_other_tests_leave_a_tests_ports_alone() {
    // Where the system's own range starts; no such file on macOS.
    let system = std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range")
        .ok()
        .and_then(|s| s.split_whitespace().next()?.parse().ok())
        .unwrap_or(49_152);
    assert!(
        FIRST + 2 * SPAN <= system,
        "the system hands out ports from {system} on"
    );
    let tests: Vec<_> = (0..8)
        .map(|_| std::thread::spawn(|| free_port_runs(5, 2)))
        .collect();
    let given: Vec<u16> = tests
        .into_iter()
        .flat_map(|t| t.join().expect("ports"))
        .flat_map(|p| [p, p + 1])
        .collect();
    let apart: std::collections::HashSet<u16> = given.iter().copied().collect();
    assert_eq!(apart.len(), 80, "each port to one test: {given:?}");
}
