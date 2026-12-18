//! Which raft group served a request, and which node leads that group: the
//! two headers of every answer the group router serves
//! (PLAN_NAMESPACES.md, "Clients that route by namespace").
//!
//! A client that routes by namespace sends each request to the leader of its
//! namespace's group, from a map it reads now and then
//! (`GET /api/v1/namespaces`). The headers let it notice, on the answer
//! itself, that the map went stale: another group served the request (the
//! queue is not where the map put it), or another node leads the group (a
//! failover). Correctness never rests on them: the router still routes and
//! fences every call.
//!
//! The HTTP edge opens a scope around each request ([`scope`]); the router
//! notes the group whose answer it returns ([`note`]) and that group's
//! leader as the group's facade knows it ([`crate::rsm::facade::Rsm::group_leader`],
//! a role read). An answer joined from several groups (a push cut by group,
//! a list asked of every group) names none: no header. Outside a scope (an
//! in-process caller, a test) a note does nothing and reads no role.

use std::cell::Cell;
use std::future::Future;

/// The group that served the answer.
pub const GROUP_HEADER: &str = "x-queen-group";
/// The node that leads that group, as the node that answered knows it; absent
/// when it does not know (an election, or a group it does not run).
pub const LEADER_HEADER: &str = "x-queen-group-leader";

/// The same two, in the word of a cluster made of sub-clusters
/// (PLAN_GROUPS_AND_MOVES_API.md): a sub-cluster's number is its data
/// group's, so both carry the same values.
pub const SUB_CLUSTER_HEADER: &str = "x-queen-sub-cluster";
pub const SUB_CLUSTER_LEADER_HEADER: &str = "x-queen-sub-cluster-leader";

/// What a request's scope holds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Noted {
    /// No group answered (nothing routed, or a call the router answered
    /// itself).
    #[default]
    Nothing,
    /// One group answered, every time it was asked.
    One { group: usize, leader: Option<u64> },
    /// More than one group's answer is in it.
    Several,
}

/// A request's slot: written only by the task that serves the request.
#[derive(Default)]
pub struct Served(Cell<Noted>);

impl Served {
    fn note(&self, group: usize, leader: impl FnOnce() -> Option<u64>) {
        let next = match self.0.get() {
            Noted::Nothing => Noted::One {
                group,
                leader: leader(),
            },
            // The same group again (a read, then the call): its latest word
            // on who leads.
            Noted::One { group: g, .. } if g == group => Noted::One {
                group,
                leader: leader(),
            },
            Noted::One { .. } | Noted::Several => Noted::Several,
        };
        self.0.set(next);
    }

    /// The one group that answered and its leader; `None` for none or
    /// several.
    pub fn get(&self) -> Option<(usize, Option<u64>)> {
        match self.0.get() {
            Noted::One { group, leader } => Some((group, leader)),
            Noted::Nothing | Noted::Several => None,
        }
    }
}

tokio::task_local! {
    static SERVED: Served;
}

/// Run `f` (a request's handling) with a slot the router notes into, and
/// answer with what it noted ([`Served::get`]).
pub async fn scope<F: Future>(f: F) -> (F::Output, Option<(usize, Option<u64>)>) {
    let mut f = std::pin::pin!(SERVED.scope(Served::default(), f));
    let out = f.as_mut().await;
    let served = f.as_mut().take_value().and_then(|s| s.get());
    (out, served)
}

/// Note that group `group` answered the request in flight; `leader` is asked
/// only inside a scope.
pub fn note(group: usize, leader: impl FnOnce() -> Option<u64>) {
    let _ = SERVED.try_with(|s| s.note(group, leader));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn one_group_is_named_with_its_leader_and_several_or_none_are_not() {
        let (out, served) = scope(async {
            note(1, || Some(5));
            7
        })
        .await;
        assert_eq!((out, served), (7, Some((1, Some(5)))));

        // The same group twice: its last word on its leader.
        let (_, served) = scope(async {
            note(2, || Some(4));
            note(2, || None);
        })
        .await;
        assert_eq!(served, Some((2, None)));

        // Two groups in one answer: neither.
        let (_, served) = scope(async {
            note(0, || Some(1));
            note(1, || Some(5));
            note(0, || Some(1));
        })
        .await;
        assert_eq!(served, None);

        // Nothing noted: nothing.
        let (_, served) = scope(async {}).await;
        assert_eq!(served, None);

        // Calls joined in one task note into the same scope.
        let (_, served) = scope(async {
            futures_util::future::join(async { note(3, || Some(9)) }, async {
                note(3, || Some(9))
            })
            .await;
        })
        .await;
        assert_eq!(served, Some((3, Some(9))));
    }

    #[tokio::test]
    async fn outside_a_scope_a_note_does_nothing_and_asks_nothing() {
        note(1, || panic!("the leader is read only inside a scope"));
        // A scope's slot is its own: a scope inside another, or one after,
        // starts empty.
        let (_, outer) = scope(async {
            note(1, || Some(5));
            let (_, inner) = scope(async {}).await;
            assert_eq!(inner, None);
        })
        .await;
        assert_eq!(outer, Some((1, Some(5))));
    }
}
