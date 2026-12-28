//! The lists of a tenant while one of its namespaces changes hands: each is
//! whole, or says which sub-cluster it lacks (`crate::rsm::lives`).
//!
//! Until 2026-12-28 a list read between the give-away and the take came without
//! the namespace's queues and said that nothing was missing. So did one that a
//! node had a part in which did not know yet that the namespace had come.

use std::sync::Mutex;

use super::super::parts::Part;
use super::*;
use crate::rsm::facade::groups::GroupRouter;
use crate::rsm::facade::ApiOut;

/// Out of the tenant's home, between two other groups, back into the home, and
/// the home itself, with `billing` in it.
const MOVES: [(&str, usize, usize); 4] = [
    ("billing", 0, 1),
    ("billing", 1, 2),
    ("billing", 1, 0),
    ("", 0, 1),
];

/// A list that has `billing.orders`, which group `g` reads.
#[derive(Clone, Copy, Debug)]
struct List {
    path: &'static str,
    /// It is whole, or refused: programs act on it.
    to_programs: bool,
}

const LISTS: [List; 6] = [
    List {
        path: "/api/v1/resources/queues",
        to_programs: false,
    },
    List {
        path: "/api/v1/resources/queues?stats=cached",
        to_programs: true,
    },
    List {
        path: "/api/v1/resources/queues?stats=lanes",
        to_programs: true,
    },
    List {
        path: "/api/v1/consumer-groups",
        to_programs: false,
    },
    List {
        path: "/api/v1/consumer-groups/g",
        to_programs: false,
    },
    List {
        path: "/api/v1/consumer-groups/positions",
        to_programs: true,
    },
];

impl List {
    async fn of(self, r: &dyn Rsm, ctx: ReqCtx) -> ApiOut {
        let (path, query) = match self.path.split_once('?') {
            Some((p, q)) => (p, Some(q.to_string())),
            None => (self.path, None),
        };
        let (method, body) = match path.ends_with("/positions") {
            true => ("POST", json!({"consumerGroup": "g"}).to_string()),
            false => ("GET", String::new()),
        };
        let req = ApiReq {
            method: method.into(),
            path: path.into(),
            query,
            body: body.into_bytes(),
        };
        let out = r.api(ctx, req).await;
        out.unwrap_or_else(|e| panic!("{self:?}: {e}"))
    }

    /// As an operator reads it.
    async fn read(self, r: &dyn Rsm) -> Said {
        let mut ctx = ctx();
        ctx.sees_sub_clusters = true;
        let out = self.of(r, ctx).await;
        let times = out.body.matches("\"billing.orders\"").count();
        (out.status, out.missing, times)
    }

    /// Group `g`'s part of it, now.
    async fn part(self, g: &RaftFacade) -> ApiOut {
        let mut ctx = ctx();
        ctx.part_of_list = true;
        self.of(g, ctx).await
    }

    fn names_groups(self) -> bool {
        self.path.starts_with("/api/v1/consumer-groups") && !self.to_programs
    }

    fn lacks(self, group: usize) -> Said {
        match self.path.ends_with("/g") {
            // Nobody has the group: no list to mark.
            true => (503, None, 0),
            false => (
                if self.to_programs { 503 } else { 200 },
                Some(vec![group]),
                0,
            ),
        }
    }
}

/// The status of a list, what it lacks, and how often it names the queue.
type Said = (u16, Option<Vec<usize>>, usize);

/// `billing.orders` in group `at`, which group `g` reads, and each list of it.
async fn listed_in(gs: &[Arc<RaftFacade>], at: usize) -> Vec<(List, Said)> {
    orders_in(gs, at).await;
    let popped = pop(&*gs[at], "billing.orders", Some("g"), 1).await;
    ack_all(&*gs[at], &popped.expect("pop"), "g", "completed").await;
    let r = router_of(gs);
    let mut whole = Vec::new();
    for list in LISTS {
        let said = list.read(&r).await;
        assert!(matches!(said, (200, None, 1..)), "{list:?}: {said:?}");
        whole.push((list, said));
    }
    whole
}

/// A node that says `answers` one after the other, and then the last one again.
fn node_that_says(answers: Vec<ApiOut>) -> Arc<dyn Rsm> {
    let left = Mutex::new(answers);
    Arc::new(Part::new(move |_, _| {
        let mut left = left.lock().unwrap();
        let last = left.len() == 1;
        Some(Ok(if last {
            left[0].clone()
        } else {
            left.remove(0)
        }))
    }))
}

/// A router over `gs`, with `node` for group `of`.
fn router_with(gs: &[Arc<RaftFacade>], of: usize, node: Arc<dyn Rsm>) -> GroupRouter {
    let mut groups: Vec<Arc<dyn Rsm>> = gs.iter().map(|f| f.clone() as Arc<dyn Rsm>).collect();
    groups[of] = node;
    GroupRouter::with_namespaces(groups, TENANT_GROUPS, HashMap::new())
}

/// The driver of a move of `ns` dies after `step`.
async fn dies_after(
    gs: &[Arc<RaftFacade>],
    (ns, from, to): (&str, usize, usize),
    step: &'static str,
) {
    let opts = MoveOptions {
        die_after: Some(step),
        ..MoveOptions::default()
    };
    let s = spec("m-listed", ns, from, to);
    let e = mover::run(&groups_of(gs, from, to), s, opts, &|_p| {})
        .await
        .expect_err("the driver died");
    assert_eq!(e.code, mover::DRIVER_DIED, "{}", e.message);
}

/// A list is whole while the namespace is copied, which can take minutes, and
/// while it is frozen. Between the give-away and the take it says what it lacks,
/// and programs get none; a group that nobody knows is not said to be gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_list_says_what_it_lacks_while_a_namespace_changes_hands() {
    for (ns, from, to) in MOVES {
        for step in ["copyingRows", "following", "frozen", "givenAway", "taken"] {
            let what = format!("{ns:?} from {from} to {to}, {step}");
            let dir = scratch("listed");
            let gs = open_groups(&dir, 50).await;
            let lists = listed_in(&gs, from).await;
            dies_after(&gs, (ns, from, to), step).await;
            let r = router_of(&gs);
            let given = step == "givenAway";
            for (list, whole) in &lists {
                let mut want = if given { list.lacks(to) } else { whole.clone() };
                if (ns, step) == ("", "frozen") && list.names_groups() {
                    // Which groups are Kafka's is in the home's KV, and that
                    // answers no read while it is frozen.
                    want.1 = Some(vec![from]);
                }
                assert_eq!(list.read(&r).await, want, "{what}: {list:?}");
            }
            let nobodys = "/api/v1/consumer-groups/nobody";
            let (status, body) = api(&r, "GET", nobodys, Value::Null).await;
            assert_eq!(status, if given { 503 } else { 404 }, "{what}: {body}");
            if given {
                assert_eq!(body["code"], "list_incomplete", "{what}: {body}");
                // A tenant hears that it is incomplete, and no number.
                let out = LISTS[0].of(&r, ctx()).await;
                assert_eq!(out.missing, Some(vec![]), "{what}");
                assert_eq!(watch(&gs, to).await.taken, 1, "{what}");
                for (list, whole) in lists {
                    assert_eq!(list.read(&r).await, whole, "{what}: {list:?}");
                }
            }
            drop(r);
            close(gs).await;
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}

/// The take follows the give-away within milliseconds, or the new group was read
/// before it took the namespace and the old one after it gave it away: the list
/// asks the new one again, and is whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_list_asks_again_for_a_namespace_that_nobody_had() {
    for (ns, from, to) in MOVES {
        let what = format!("{ns:?} from {from} to {to}");
        let dir = scratch("listed-again");
        let gs = open_groups(&dir, 50).await;
        let lists = listed_in(&gs, from).await;
        dies_after(&gs, (ns, from, to), "givenAway").await;
        let mut parts = Vec::new();
        for list in LISTS {
            parts.push(vec![list.part(&gs[to]).await]);
        }
        assert_eq!(watch(&gs, to).await.taken, 1, "{what}");
        for ((list, whole), mut part) in lists.into_iter().zip(parts) {
            part.push(list.part(&gs[to]).await);
            let r = router_with(&gs, to, node_that_says(part));
            assert_eq!(list.read(&r).await, whole, "{what}: {list:?}");
        }
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// The two were read at two moments, and both had it: the old one is asked again.
/// When its node is behind and still has it, what it says is old: the list has
/// the queue once, and says that the old group's part is missing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_list_has_no_queue_twice() {
    for (ns, from, to) in MOVES {
        let what = format!("{ns:?} from {from} to {to}");
        let dir = scratch("listed-twice");
        let gs = open_groups(&dir, 50).await;
        let lists = listed_in(&gs, from).await;
        let mut parts = Vec::new();
        for list in LISTS {
            parts.push(list.part(&gs[from]).await);
        }
        moves_of(&gs, "m-listed", ns, from, to).await;
        for ((list, whole), before) in lists.into_iter().zip(parts) {
            let now = list.part(&gs[from]).await;
            let r = router_with(&gs, from, node_that_says(vec![before.clone(), now]));
            assert_eq!(list.read(&r).await, whole, "{what}: {list:?}");
            let r = router_with(&gs, from, node_that_says(vec![before]));
            let want = match list.to_programs {
                true => list.lacks(from),
                false => (200, Some(vec![from]), whole.2),
            };
            assert_eq!(list.read(&r).await, want, "{what}: {list:?}");
        }
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// The node that answers for the new group is behind: it does not know of the
/// move, which is over, and the copy the old group kept is gone. Only the
/// tenant's home still says where the namespace lives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_list_says_what_a_node_that_is_behind_lacks() {
    for (ns, from, to) in MOVES {
        let what = format!("{ns:?} from {from} to {to}");
        let dir = scratch("listed-behind");
        let gs = open_groups(&dir, 50).await;
        let lists = listed_in(&gs, from).await;
        let mut before = Vec::new();
        for list in LISTS {
            before.push(list.part(&gs[to]).await);
        }
        let sp = moves_of(&gs, "m-listed", ns, from, to).await;
        left_as(&gs, &sp, LeftCopy::Gone).await;
        // The home that is behind says that the old group has it.
        let lacks = if to == 0 { from } else { to };
        for ((list, whole), before) in lists.into_iter().zip(before) {
            let r = router_with(&gs, to, node_that_says(vec![before]));
            assert_eq!(list.read(&r).await, list.lacks(lacks), "{what}: {list:?}");
            let r = router_of(&gs);
            assert_eq!(list.read(&r).await, whole, "{what}: {list:?}");
        }
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}
