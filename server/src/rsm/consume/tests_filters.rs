//! A pop of a queue that its group filters.
//!
//! Such a group reads a hidden queue of its own ([`crate::rsm::route`]). A
//! node that has not applied yet that the group filters still names the queue
//! itself. The engine refuses the pop, and leaves nothing of the group on the
//! queue. What the node does then is in `tests/read_own_writes/changes/leader.rs`.

use std::time::{Duration, Instant};

use tokio::sync::oneshot::error::TryRecvError;

use super::tests::{only, qcfg, H};
use super::wall_us;
use crate::rsm::batcher::{Command, Reply};
use crate::rsm::effect::Pid;
use crate::rsm::route::{hidden_queue, GROUP_FILTERS};

/// From now on group `g` filters queue `q`: its hidden queue is in the queue's
/// list of readers, as apply writes it.
fn filter(h: &mut H) {
    let mut cfg = qcfg();
    cfg.route_mut().readers.push(hidden_queue("q", "g"));
    h.queue("q", cfg);
}

/// The pop is to be sent again, and group `g` has neither a row on `q` nor a
/// cursor on its partition `pid`.
fn refused(h: &mut H, reply: &Reply, pid: Pid) {
    let again = matches!(reply, Reply::Refused(r) if r.retryable && r.code == GROUP_FILTERS);
    assert!(again, "{reply:?}");
    assert_eq!(h.checkpoint(), 0, "nothing to write");
    assert!(!h.group_exists("q", "g"));
    assert!(h.cursor(pid, "g").is_none());
}

/// Both pops got the message, whatever the filter said of it. The first one
/// registered the group on the queue, and the second one left its cursor there.
#[test]
fn a_pop_of_a_queue_that_its_group_filters_is_refused() {
    for part in [None, Some("p0")] {
        let mut h = H::new("filters");
        let pid = h.push("q", "p0", &["a"]);
        filter(&mut h);
        let mut c = h.pop_cmd("q", "g", "w");
        c.partition = part.map(str::to_string);
        let reply = h.serve(match part {
            Some(_) => Command::PopPinned(c),
            None => Command::PopWildcard(c),
        });
        refused(&mut h, &reply, pid);
        // Another group reads the queue whole.
        only(h.wildcard("q", "whole", "w"));
    }
}

/// A pop of a partition by name does not register its group, so the group can
/// begin to filter the queue while the pop waits. The next message went to the
/// pop, whatever the filter said of it, and the group's cursor stayed there.
#[test]
fn a_pop_that_waits_is_refused_once_its_group_filters_the_queue() {
    let mut h = H::new("filters-waiting");
    h.queue("q", qcfg());
    let pid = h.create_partition("q", "p0");
    let mut c = h.pop_cmd("q", "g", "w");
    c.partition = Some("p0".to_string());
    c.wait = true;
    c.deadline_us = wall_us() + 60_000_000;
    h.now = wall_us();
    let mut waits = h.later(Command::PopPinned(c));
    filter(&mut h);
    h.push("q", "p0", &["a"]);
    let end = Instant::now() + Duration::from_secs(30);
    let reply = loop {
        match waits.try_recv() {
            Ok(reply) => break reply,
            Err(TryRecvError::Closed) => panic!("the answer was dropped"),
            Err(TryRecvError::Empty) => assert!(Instant::now() < end, "the pop still waits"),
        }
        h.checkpoint();
        std::thread::sleep(Duration::from_millis(1));
    };
    refused(&mut h, &reply, pid);
}
