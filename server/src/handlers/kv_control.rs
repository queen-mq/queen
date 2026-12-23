//! The KV and timer limits and switches on every node, and what the limits are
//! checked against.
//!
//! A limit or a switch is a replicated row, and a call is checked against this
//! process's memory (`AppState::quota`, `AppState::switches`). The node that
//! served a change has it there at once (`raft::apply_local_control`). The loop
//! here reads the rows from the node's own store each second, so every node has
//! it within about a second of applying it. Until 2026-12-23 the other nodes
//! read the rows when they started and never again: a KV stopped by its switch
//! went on through two nodes of three.
//!
//! The loop also takes the counts that the gate asks for, of what the tenants
//! with a limit hold (`crate::quota`, "WHO MEASURES, AND WHEN").

use std::sync::{Arc, Weak};
use std::time::Duration;

use serde_json::json;
use tokio::sync::Semaphore;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::MissedTickBehavior;

use super::raft::quota_limits;
use super::AppState;
use crate::quota::{Count, Measure, Quotas};
use crate::rsm::facade::{Deadline, KvCaps, ReqCtx};

/// How often the rows are read.
const FOLLOW_EVERY: Duration = Duration::from_secs(1);

/// How long one count may take, the wait for a group without a leader included.
const COUNT_WAIT: Duration = Duration::from_secs(30);

/// A count that is waited for this long is worth a line in the log. Before
/// that it can be a group that changes its leader.
const COUNT_LATE: Duration = Duration::from_secs(30);

/// Start the loop. The binary and the embedded library both call this once,
/// also on a node that is alone: what expires or is deleted there has to come
/// off its counts too, and the library learns of a change in this way only.
///
/// It does not keep the node: once the last user of `st` is gone, it ends.
pub fn spawn_kv_control(st: &Arc<AppState>) -> JoinHandle<()> {
    let quota = st.quota.clone();
    let node = Arc::downgrade(st);
    tokio::spawn(async move {
        let mut follow = tokio::time::interval(FOLLOW_EVERY);
        follow.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut clock = tokio::time::interval(quota.count_every());
        clock.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut counts = JoinSet::new();
        loop {
            tokio::select! {
                _ = follow.tick() => match node.upgrade() {
                    Some(st) => follow_rows(&st).await,
                    None => return,
                },
                _ = clock.tick() => quota.ask_counts(),
                _ = quota.count_asked() => {}
                Some(_) = counts.join_next() => {}
            }
            for count in quota.start_counts() {
                counts.spawn(count_one(node.clone(), quota.clone(), count));
            }
        }
    })
}

/// Bring this process in line with the rows of the node's own store: the three
/// switches, and every tenant's limits. Rows that cannot be read change
/// nothing.
async fn follow_rows(st: &AppState) {
    let rsm = st.rsm.clone();
    // On a thread that may block: a cluster can have thousands of tenants.
    let Ok(Some(rows)) = tokio::task::spawn_blocking(move || rsm.kv_control()).await else {
        return;
    };
    st.switches.set_kv(rows.kv_enabled);
    st.switches
        .set_timers_schedule(rows.timers_schedule_enabled);
    st.switches.set_timers_fire(rows.timers_fire_enabled);
    let limits = rows
        .grants
        .iter()
        .map(|(tenant, grant)| (tenant.clone(), quota_limits(grant)))
        .collect();
    st.quota.set_limits(limits);
}

/// Count what a tenant holds and tell the gate. Then rest, so that the next
/// count of the same tenant does not follow at once.
async fn count_one(node: Weak<AppState>, quota: Arc<Quotas>, count: Count) {
    /// How many counts this node waits for at a time.
    static TURNS: Semaphore = Semaphore::const_new(16);
    static FAILED: crate::obs::Sampler = crate::obs::Sampler::new(60_000);
    let turn = TURNS.acquire().await;
    let Some(st) = node.upgrade() else {
        return;
    };
    let [rows, bytes, timers] = count.caps;
    let caps = KvCaps {
        rows,
        bytes,
        timers,
    };
    let ctx = ReqCtx::new(&count.tenant, Deadline::after(COUNT_WAIT));
    let answer = st.rsm.kv_usage(ctx, caps).await;
    drop(st);
    drop(turn);
    let rest = match answer {
        Ok(held) => {
            quota.counted(
                &count,
                Measure {
                    kv_rows: held.rows,
                    kv_bytes: held.bytes,
                    timer_rows: held.timers,
                    computed_at_ms: crate::util::now_epoch_ms(),
                },
            );
            // Whatever a tenant writes, a tenth of the time goes to its counts.
            (held.took * 9).max(Duration::from_millis(20))
        }
        Err(e) => {
            let waited = quota.waited(&count.tenant);
            if waited >= COUNT_LATE {
                if let Some(suppressed) = FAILED.tick_now() {
                    tracing::warn!(
                        target: "rsm",
                        tenant = %count.tenant,
                        error = %e,
                        waited_s = waited.as_secs(),
                        suppressed,
                        "the KV rows and timers of a tenant with a limit cannot be counted: until \
                         they are, the limit is checked against the last count and what this node \
                         let in since. The node goes on trying; the error says which part of the \
                         cluster to look at"
                    );
                }
            }
            Duration::from_secs(1)
        }
    };
    tokio::time::sleep(rest).await;
    quota.count_ended(count);
}

/// `body`, the state machine's answer about the KV and timer switches, with
/// what this node's gate says beside them ([`crate::quota::GateStatus`]): the
/// state machine does not know it. Until 2026-12-23 the three fields were
/// always 0, null and 0.
pub(super) fn with_gate_status(quota: &Quotas, body: String) -> String {
    let Ok(serde_json::Value::Object(mut answer)) = serde_json::from_str(&body) else {
        return body;
    };
    let gate = quota.status();
    answer.insert("quotaTenants".into(), json!(gate.tenants));
    answer.insert("quotaAgeMs".into(), json!(gate.waited_ms));
    answer.insert("quotaHot".into(), json!(gate.hot));
    serde_json::Value::Object(answer).to_string()
}

// The three-node test (`rsm/tests/raft_cluster/kv_control.rs`) runs the brokers
// of this one.
#[cfg(test)]
#[path = "../tests_unit/kv_control.rs"]
pub(crate) mod kv_control_tests;
