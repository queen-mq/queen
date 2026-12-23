//! The KV receiver of the real facade (PLAN_RAFT.md WP-2.2): 024's surface
//! (`kv_apply_v1`, `kv_list_v1`, `kv_namespaces_v1`) on the RSM.
//!
//! The receiver's half of the split `rsm/planner/kv.rs` describes:
//!
//! 1. **Pass 1** — [`parse_ops`](kvp::parse_ops): every shape and budget
//!    refusal of 024, before anything is submitted. A refused call costs no
//!    planning and writes nothing.
//! 2. **Writes** — a call with at least one write is ONE [`Command::Kv`],
//!    planned serially and answered once its entry is committed AND applied on
//!    this node (I4). A call with none never enters the planner.
//! 3. **Reads** — of a call that writes: rendered by apply right after the
//!    call's own last effect, before any later command's
//!    ([`crate::rsm::kv_reads`]), so they see the call's own writes, as 024's
//!    phase ordering does, and nothing planned after it (reading the applied
//!    state once the entry had applied let two calls each read the other's
//!    write: Jepsen W4, G1c) — a request-id hit too (a forwarding retry of an
//!    entry an earlier attempt committed): it waits for this node's apply to
//!    render it, and is never read off the state as it is later. Of a
//!    read-only call: evaluated here, off this node's applied state, at an
//!    entry boundary ([`crate::rsm::store::EntryGate`]: the RAM keyspaces are
//!    read live, and a read in the middle of an entry saw half of a batch —
//!    Jepsen W4, G-single). Their bytes never enter the log (D7). One read
//!    budget per call, spent in 024's apply order.
//!
//! 4. **A put with a ttl** — answered at its own position too, for the one
//!    thing only that position can say: when THIS write expires. The planner
//!    stamps the ttl when it plans; an entry that commits late (a leader
//!    without its quorum, a hand-over) lands with a lifetime that has run
//!    out, and by the time the receiver reads the state another claim may
//!    already own the row. Apply renders `expiresAt` from the row while it is
//!    still the write's own, and the receiver answers a put that is already
//!    expired as not applied, `reason: "expired"` (`kvp::expire_late_puts`;
//!    Jepsen W25: two holders of one claim). A transaction's riders are not
//!    judged: the transaction committed, and says so.
//!
//! The store reads run on the blocking pool inside one read transaction (pin
//! 2, I15), under the request's deadline.

use crate::rsm::batcher::{Command, Reply};
use crate::rsm::entry::{KvOpOutcome, Outcome};
use crate::rsm::planner::kv::{self as kvp, KvCommand, KvInvalid, KvOp};
use crate::rsm::store::{keys, rows, Keyspace, Reads, Store, StoreError, TypedReads};

use super::super::{KvCaps, KvFailure, KvListReq, KvOut, KvReq, KvUsage, ReqCtx, RsmError};
use super::{reply_error, wall_micros, RaftFacade};

/// The answer apply rendered for a registered call (a KV call, or a
/// transaction's KV rider), waiting for this node's apply to pass the call's
/// entry: at once when the reply came from that apply (`at: Some`), a little
/// later after a request-id hit. `None` when the deadline passes first.
pub(super) async fn rendered(
    reg: &crate::rsm::kv_reads::Registration,
    ctx: &ReqCtx,
) -> Option<Result<Vec<serde_json::Value>, String>> {
    let mut pause = std::time::Duration::from_millis(1);
    loop {
        if let Some(answer) = reg.take() {
            return Some(answer);
        }
        let left = ctx.deadline.remaining();
        if left.is_zero() {
            return None;
        }
        tokio::time::sleep(pause.min(left)).await;
        pause = (pause * 2).min(std::time::Duration::from_millis(20));
    }
}

/// The first of `kv_namespaces` whose namespace lives in another group, as
/// its [`crate::namespaces::WRONG_GROUP`] refusal, on committed rows: what a
/// read that never reaches the planner is fenced by. Or the first that
/// `owners` says another sub-cluster may have taken back: a refusal to be sent
/// again.
fn refused_namespace(
    r: &dyn Reads,
    place: &crate::namespaces::GroupPlace,
    owners: &crate::rsm::moving::OwnerStates,
    tenant: &str,
    kv_namespaces: &[(String, Option<String>)],
) -> crate::rsm::store::Result<Option<crate::rsm::planner::Refusal>> {
    let mut judged: Vec<String> = Vec::new();
    for (kv_ns, key) in kv_namespaces {
        // The catalog's and the cross steps' rows are this group's own: a
        // namespace group keeps its acceptances and its steps there too.
        if kv_ns == crate::namespaces::CATALOG_KV_NS || kv_ns == crate::namespaces::CROSS_KV_NS {
            continue;
        }
        // An alias gives the KV namespace, or a lock's permits, to another
        // namespace (part 5).
        let owner = crate::rsm::owner::StoreOwner(r);
        let ns = match crate::rsm::owner::kv_owner(&owner, tenant, kv_ns, key.as_deref()) {
            crate::rsm::owner::Owner::Namespace(k) => k.namespace,
            _ => continue,
        };
        if judged.contains(&ns) {
            continue;
        }
        if owners.unconfirmed(&crate::rsm::owner::NsKey::new(tenant, &ns)) {
            let refused = crate::rsm::planner::moving::waits_for_the_catalog(&ns);
            return Ok(Some(refused));
        }
        if let Err(refused) =
            crate::rsm::planner::catalog::namespace_here_committed(r, place, tenant, &ns, None)?
        {
            return Ok(Some(refused));
        }
        judged.push(ns);
    }
    Ok(None)
}

/// A refusal of the namespace fence, in the KV vocabulary: a `400` whose
/// reason the router reads back.
/// Why a read-only call's local read stopped short of its answer.
enum ReadStop {
    /// The namespace fence refused it.
    Refused(crate::rsm::planner::Refusal),
    /// A key it reads is held by a step across namespaces: read again once
    /// the step finished here ([`held_read`]).
    Held,
}

/// Whether a read-only call reads a key a step across namespaces holds in
/// this group (`planner/cross.rs`): `get`, `getMany` by their keys,
/// `getPrefix` by the held keys its page reaches. Such a read waits for the
/// step to finish here, as a write of the key does: the step's other groups
/// may have finished already, and the value here is the one before it — a
/// reader would see the step half done. One probe when the tenant holds
/// nothing (no step in flight), which is the whole cost of every other read.
fn held_read(
    r: &dyn Reads,
    tenant: &str,
    ops: &[KvOp],
    now: i64,
) -> crate::rsm::store::Result<bool> {
    use crate::rsm::planner::cross::{any_hold, hold_of, holds_under};
    if !any_hold(r, tenant)? {
        return Ok(false);
    }
    for op in ops {
        match op {
            KvOp::Get { ns, key } => {
                if hold_of(r, tenant, ns, key)?.is_some() {
                    return Ok(true);
                }
            }
            KvOp::GetMany { ns, keys } => {
                for key in keys {
                    if hold_of(r, tenant, ns, key)?.is_some() {
                        return Ok(true);
                    }
                }
            }
            KvOp::GetPrefix {
                ns,
                prefix,
                after,
                limit,
                ..
            } => {
                let held = holds_under(r, tenant, ns, prefix, after.as_deref())?;
                if held.is_empty() {
                    continue;
                }
                // Only a held key its page reaches. Keys only, the page
                // reaches at least as far as the call's own (its byte
                // budget cuts fewer rows).
                let page = kvp::page_of(
                    r,
                    tenant,
                    ns,
                    prefix,
                    after.as_deref(),
                    *limit,
                    true,
                    false,
                    now,
                    kvp::MAX_READ_BYTES,
                    kvp::ts_list,
                )?;
                let end = page.next_after.filter(|_| page.truncated);
                if held
                    .iter()
                    .any(|(k, _)| end.as_deref().is_none_or(|e| k.as_str() <= e))
                {
                    return Ok(true);
                }
            }
            _ => {}
        }
    }
    Ok(false)
}

/// How long a read of a held key waits before it reads again: from 1 ms,
/// doubling, at most 200 ms (as the facade sends a refused write again).
fn next_wait(wait: std::time::Duration) -> std::time::Duration {
    (wait * 2).min(std::time::Duration::from_millis(200))
}

/// What `tenant` holds in this group ([`super::super::Rsm::kv_usage`]).
///
/// Not counted: the broker's own rows (the tenant's directory, the steps
/// across namespaces), and the rows of a namespace that sleeps here, which are
/// a move's copy: the group that serves the namespace counts them.
pub(super) fn usage_of<R: Reads + ?Sized>(
    r: &R,
    tenant: &str,
    now_us: i64,
    caps: KvCaps,
) -> crate::rsm::store::Result<KvUsage> {
    use crate::namespaces::{lock_name_of_key, LOCKS_KV_NS};
    use crate::rsm::owner::{kv_owner, queue_owner, Owner, StoreOwner};
    let began = std::time::Instant::now();
    let asleep = crate::rsm::moving::Asleep::of(r, tenant)?;
    let owners = StoreOwner(r);
    let served = |owner: Owner| match owner {
        Owner::Namespace(k) => !asleep.has(&k.namespace),
        Owner::Tenant(_) | Owner::Group | Owner::Node => false,
    };
    // Nothing more to learn about `n`. The walk goes on until that is so of all
    // it counts, so what it finds under a limit is exact.
    let enough = |n: i64, cap: Option<i64>| cap.is_none_or(|max| n > max);
    let mut out = KvUsage::default();
    let mut bad: Option<StoreError> = None;
    if caps.rows.is_some() || caps.bytes.is_some() {
        // How the keys of the owner the walk is at start, and whether its rows
        // count: they follow each other, so it is looked up once.
        let mut run: (Vec<u8>, bool) = (Vec::new(), false);
        let all = keys::kv_tenant_prefix(tenant);
        r.scan_raw(Keyspace::Kv, &[], &all, usize::MAX, &mut |key, value| {
            if run.0.is_empty() || !key.starts_with(&run.0) {
                let Some((_, kv_ns, name)) = keys::kv_parts(key) else {
                    bad = Some(StoreError::corrupt(Keyspace::Kv, "kv key"));
                    return false;
                };
                // An alias can give one lock of the default namespace to
                // another one, which may sleep while the rest does not: the
                // permits of each lock are looked up.
                let start = if kv_ns != LOCKS_KV_NS || asleep.nothing() {
                    keys::kv_ns_prefix(tenant, &kv_ns)
                } else {
                    match lock_name_of_key(&name) {
                        Some(lock) => {
                            let permits = format!("{lock}{}", crate::locks::SLOT_SEP);
                            keys::kv(tenant, &kv_ns, &permits)
                        }
                        None => Vec::new(),
                    }
                };
                run = (
                    start,
                    served(kv_owner(&owners, tenant, &kv_ns, Some(&name))),
                );
            }
            if !run.1 {
                return true;
            }
            match rows::kv_size(value) {
                Ok((bytes, expires)) => {
                    if expires.is_none_or(|at| at > now_us) {
                        out.rows += 1;
                        out.bytes = out.bytes.saturating_add(bytes as i64);
                    }
                }
                Err(e) => {
                    bad = Some(StoreError::corrupt(Keyspace::Kv, format!("{e}")));
                    return false;
                }
            }
            !(enough(out.rows, caps.rows) && enough(out.bytes, caps.bytes))
        })?;
    }
    if caps.timers.is_some() {
        let mut run: (Vec<u8>, bool) = (Vec::new(), true);
        let all = keys::timers_tenant_prefix(tenant);
        r.scan_raw(Keyspace::Timers, &[], &all, usize::MAX, &mut |key, _| {
            if !asleep.nothing() && (run.0.is_empty() || !key.starts_with(&run.0)) {
                let Some((_, queue, _)) = keys::timers_parts(key) else {
                    bad = Some(StoreError::corrupt(Keyspace::Timers, "timer key"));
                    return false;
                };
                run = (
                    keys::timers_prefix(tenant, &queue),
                    served(queue_owner(&owners, tenant, &queue)),
                );
            }
            out.timers += i64::from(run.1);
            !enough(out.timers, caps.timers)
        })?;
    }
    if let Some(e) = bad {
        return Err(e);
    }
    out.took = began.elapsed();
    Ok(out)
}

fn refused_kv(r: crate::rsm::planner::Refusal) -> KvFailure {
    // A tenant's home that pauses while it moves, or a namespace that waits
    // for the cluster's catalog: a 400 would tell the client to give up.
    if r.retryable {
        return KvFailure::Rsm(RsmError::Retry { leader_hint: None });
    }
    KvFailure::Invalid {
        status: 400,
        reason: r.code,
        detail: r.message,
    }
}

fn invalid(e: KvInvalid) -> KvFailure {
    KvFailure::Invalid {
        status: e.status,
        reason: e.reason.to_string(),
        detail: e.detail,
    }
}

impl RaftFacade {
    /// D20: an op minted at a catalogue version the cluster is not at yet is
    /// not sent — a member on an older release, should it lead, cannot decode
    /// the command that carries it. The window is a rolling upgrade (the
    /// leader raises the version once its last member runs this release), so
    /// the answer is the retryable one, with the reason spelled out.
    pub(crate) fn kv_ops_admitted(&self, ops: &[KvOp]) -> Result<(), KvFailure> {
        let need = ops
            .iter()
            .map(KvOp::min_cluster_version)
            .max()
            .unwrap_or(crate::rsm::effect::VERSION_1);
        if self.cluster_allows(need) {
            return Ok(());
        }
        Err(KvFailure::NotYet {
            reason: format!("kv_check_needs_cluster_version_{need}"),
            detail: format!(
                "the check op needs cluster version {need} and this cluster is at {}: a member \
                 still runs an older release. It rises by itself once every member is upgraded",
                self.cluster_version()
            ),
        })
    }

    /// `POST /api/v1/kv` and the path routes (024 `kv_apply_v1`, HTTP surface).
    /// `raw`: the answer goes to an HTTP client (`Rsm::kv_raw`), so stored
    /// values are rendered as their own text (`kvp::render_call_raw`).
    pub(super) async fn kv_impl(
        &self,
        ctx: ReqCtx,
        req: KvReq,
        raw: bool,
    ) -> Result<KvOut, KvFailure> {
        let max_key = self.store.max_key_len();
        let ops = kvp::parse_ops(
            &req.ops,
            &ctx.tenant,
            false,
            max_key,
            kvp::max_value_bytes(),
        )
        .map_err(invalid)?;
        if ops.is_empty() {
            return Ok(KvOut {
                results: Vec::new(),
            });
        }
        super::check_kv_scope(&ctx, &ops).map_err(KvFailure::Rsm)?;
        self.kv_ops_admitted(&ops)?;

        let reads = ops.iter().any(KvOp::is_read);
        // A read-only call never reaches the planner and its namespace fence
        // (`planner/catalog.rs`): it is judged here, on the rows it reads.
        let mut fence: Option<(crate::namespaces::GroupPlace, Vec<(String, Option<String>)>)> =
            None;
        let pre: Vec<KvOpOutcome> = if ops.iter().any(KvOp::is_planned) {
            // A call with a read, or with a put that sets a ttl, is answered
            // at its own position in the log.
            let registered = (reads || ops.iter().any(KvOp::sets_ttl))
                .then(|| {
                    crate::rsm::kv_reads::global().register(ctx.request_id, &ctx.tenant, &ops, raw)
                })
                .flatten();
            let cmd = Command::Kv(KvCommand {
                request_id: ctx.request_id,
                tenant: ctx.tenant.clone(),
                ops: ops.clone(),
            });
            let reply = self.submit(&ctx, cmd).await.map_err(KvFailure::Rsm)?;
            let (o, at) = match reply {
                Reply::Done {
                    outcome: Outcome::Kv(o),
                    at,
                } => (o, at),
                Reply::Done { outcome, .. } => {
                    return Err(KvFailure::Rsm(RsmError::Internal(format!(
                        "kv got a non-kv outcome: {outcome:?}"
                    ))))
                }
                // The planner's own client refusals speak 024's vocabulary: a
                // size (§5.1's 413) or a shape.
                Reply::Refused(r) if !r.retryable => {
                    let status = if r.code.contains("too_large") {
                        413
                    } else {
                        400
                    };
                    return Err(KvFailure::Invalid {
                        status,
                        reason: r.code,
                        detail: r.message,
                    });
                }
                other => return Err(KvFailure::Rsm(reply_error(other))),
            };
            if let Some(f) = &o.failed {
                return Err(KvFailure::Precondition {
                    detail: kvp::precondition_detail(&ops, f),
                });
            }
            // §6.4: index-aligned or a broken contract, never a short answer.
            if o.results.len() != ops.len() {
                return Err(KvFailure::Rsm(RsmError::Internal(
                    "kv_result_misaligned".into(),
                )));
            }
            // A call that reads is answered at its own position only, never
            // from the state now: that can hold a later command's write (Jepsen
            // W4 leader-deaf, G1c). The entry applies on this node with the
            // call registered whatever the reply says; `at: None` is a
            // request-id hit — a forwarding retry of an entry an earlier
            // attempt committed — and this node's apply may not have passed it
            // yet, so wait for the rendering, up to the deadline.
            //
            // So is a put with a ttl that applied: the expiry of ITS row is
            // read at its own position, and nowhere else (another claim may
            // own the row by the time this node's state is read). A call
            // without a read has a position only if something of it was
            // logged, which an applied put is; one whose every write lost was
            // never logged (`Plan::Empty`), has no expiry to say, and is
            // answered below from its verdicts.
            let ttl_applied = ops
                .iter()
                .zip(&o.results)
                .any(|(op, r)| op.sets_ttl() && matches!(r, KvOpOutcome::Write(w) if w.applied));
            if reads || ttl_applied {
                // Registered ids are unique (minted here per call, D6).
                let Some(reg) = &registered else {
                    return Err(KvFailure::Rsm(RsmError::Internal(
                        "kv read: the call's id was already registered".into(),
                    )));
                };
                let _ = at;
                return match rendered(reg, &ctx).await {
                    Some(answer) => answer
                        .map(|mut results| {
                            // A put whose lifetime was over when it landed is
                            // answered as what it is: not applied.
                            kvp::expire_late_puts(&ops, &mut results, wall_micros());
                            KvOut { results }
                        })
                        .map_err(|e| KvFailure::Rsm(RsmError::Internal(format!("kv read: {e}")))),
                    // Applied, but its answer is gone: the outcome is unknown
                    // to the client, never answered from later state.
                    None => Err(KvFailure::Rsm(RsmError::Timeout)),
                };
            }
            o.results
        } else {
            // A call with a write reads after its own entry applied here, which
            // covers everything committed before it. A read-only call has no
            // entry: wait for the cluster's read index instead, or it can miss
            // a write another node already answered.
            self.linearizable(&ctx).await.map_err(KvFailure::Rsm)?;
            // The restore hold (rule 4): no read either, until the catalog's
            // moves were checked: a namespace that left may still look here.
            if self.engine.owners().held() {
                return Err(KvFailure::Rsm(RsmError::Retry { leader_hint: None }));
            }
            fence = Some((
                self.place.clone(),
                ops.iter()
                    .map(|op| (op.ns().to_string(), op.first_key().map(str::to_string)))
                    .collect(),
            ));
            vec![KvOpOutcome::Deferred; ops.len()]
        };

        // No read and no ttl put that applied got here with a write: those
        // are answered at their position, above. A read-only call that reads
        // a key a step holds reads again once the step finished here
        // ([`held_read`]), until its deadline.
        let read_only = fence.is_some();
        let mut wait = std::time::Duration::from_millis(1);
        let results = loop {
            let (ops, pre, fence) = (ops.clone(), pre.clone(), fence.clone());
            let owners = self.engine.owners().clone();
            let read = self
                .kv_read(&ctx, true, move |r, tenant, now| {
                    if let Some((place, kv_namespaces)) = &fence {
                        let refused = refused_namespace(r, place, &owners, tenant, kv_namespaces)?;
                        if let Some(refused) = refused {
                            return Ok(Err(ReadStop::Refused(refused)));
                        }
                    }
                    if read_only && held_read(r, tenant, &ops, now)? {
                        return Ok(Err(ReadStop::Held));
                    }
                    Ok(Ok(if raw {
                        kvp::render_call_raw(r, tenant, &ops, &pre, now)?
                    } else {
                        kvp::render_call(r, tenant, &ops, &pre, now)?
                    }))
                })
                .await?;
            match read {
                Ok(results) => break results,
                Err(ReadStop::Refused(refused)) => return Err(refused_kv(refused)),
                Err(ReadStop::Held) => {
                    if ctx.deadline.expired() {
                        return Err(KvFailure::Rsm(RsmError::Timeout));
                    }
                    tokio::time::sleep(wait.min(ctx.deadline.remaining())).await;
                    wait = next_wait(wait);
                }
            }
        };
        Ok(KvOut { results })
    }

    /// `POST /api/v1/resources/kv/list` (`kv_list_v1`).
    pub(super) async fn kv_list_impl(
        &self,
        ctx: ReqCtx,
        req: KvListReq,
    ) -> Result<String, KvFailure> {
        // The namespace charset, and nothing else: the prefix is free text and
        // a prefix no key can carry is a page with no rows, not an error.
        kvp::check_namespace(Some(&req.namespace)).map_err(invalid)?;
        // CLAMPED, never refused (§5.5), here and only here.
        let limit = req
            .limit
            .map(|l| l.clamp(1, kvp::PREFIX_CAP as i64) as usize)
            .unwrap_or(kvp::PREFIX_DEFAULT);
        let after = req.after.clone().filter(|a| !a.is_empty());
        self.linearizable(&ctx).await.map_err(KvFailure::Rsm)?;
        let place = self.place.clone();
        // A page that reaches a key a step holds is read again once the step
        // finished here ([`held_read`]), until the deadline.
        let mut wait = std::time::Duration::from_millis(1);
        loop {
            let (place, req, after) = (place.clone(), req.clone(), after.clone());
            let owners = self.engine.owners().clone();
            let read = self
                .kv_read(&ctx, false, move |r, tenant, now| {
                    // The namespace fence (`planner/catalog.rs`), on the rows it reads.
                    let scope = [(req.namespace.clone(), Some(req.prefix.clone()))];
                    let refused = refused_namespace(r, &place, &owners, tenant, &scope)?;
                    if let Some(refused) = refused {
                        return Ok(Err(ReadStop::Refused(refused)));
                    }
                    let page = kvp::page_of(
                        r,
                        tenant,
                        &req.namespace,
                        &req.prefix,
                        after.as_deref(),
                        limit,
                        req.keys_only,
                        req.include_expired,
                        now,
                        kvp::MAX_READ_BYTES,
                        kvp::ts_list,
                    )?;
                    if crate::rsm::planner::cross::any_hold(r, tenant)? {
                        let end = page.next_after.clone().filter(|_| page.truncated);
                        let held = crate::rsm::planner::cross::holds_under(
                            r,
                            tenant,
                            &req.namespace,
                            &req.prefix,
                            after.as_deref(),
                        )?;
                        if held
                            .iter()
                            .any(|(k, _)| end.as_deref().is_none_or(|e| k.as_str() <= e))
                        {
                            return Ok(Err(ReadStop::Held));
                        }
                    }
                    Ok(Ok(serde_json::json!({
                        "rows": page.rows,
                        "truncated": page.truncated,
                        "nextAfter": page.next_after,
                        "bytes": page.bytes,
                    })
                    .to_string()))
                })
                .await?;
            match read {
                Ok(page) => return Ok(page),
                Err(ReadStop::Refused(refused)) => return Err(refused_kv(refused)),
                Err(ReadStop::Held) => {
                    if ctx.deadline.expired() {
                        return Err(KvFailure::Rsm(RsmError::Timeout));
                    }
                    tokio::time::sleep(wait.min(ctx.deadline.remaining())).await;
                    wait = next_wait(wait);
                }
            }
        }
    }

    /// `GET /api/v1/resources/kv/namespaces` (`kv_namespaces_v1`).
    pub(super) async fn kv_namespaces_impl(&self, ctx: ReqCtx) -> Result<String, KvFailure> {
        self.linearizable(&ctx).await.map_err(KvFailure::Rsm)?;
        self.kv_read(&ctx, false, |r, tenant, _now| {
            Ok(kvp::namespaces_of(r, tenant)?.to_string())
        })
        .await
    }

    /// What the tenant holds in this group ([`usage_of`]), after every write
    /// that was answered before the call.
    pub(super) async fn kv_usage_impl(
        &self,
        ctx: ReqCtx,
        caps: KvCaps,
    ) -> Result<KvUsage, RsmError> {
        // How many counts walk rows on this node at a time, whoever asked. The
        // clients' reads run on the same threads.
        static WALKS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
        self.linearizable(&ctx).await?;
        // The restore hold (rule 4): a namespace that left may still look here,
        // and would count twice. So may one that was taken back while this node
        // was down.
        let owners = self.engine.owners();
        if owners.held() || owners.unconfirmed_of(&ctx.tenant) {
            return Err(RsmError::Retry { leader_hint: None });
        }
        let turn = match tokio::time::timeout(ctx.deadline.remaining(), WALKS.acquire()).await {
            Ok(Ok(turn)) => turn,
            Ok(Err(e)) => return Err(RsmError::Internal(format!("kv usage: {e}"))),
            Err(_) => return Err(RsmError::Timeout),
        };
        let counted = self
            .kv_read(&ctx, false, move |r, tenant, now| {
                // To the end of the walk, also when nobody waits for it any more.
                let _turn = turn;
                usage_of(r, tenant, now, caps)
            })
            .await;
        counted.map_err(|e| match e {
            KvFailure::Rsm(e) => e,
            e => RsmError::Internal(format!("kv usage: {e:?}")),
        })
    }

    /// Run `f` over ONE read transaction on the blocking pool (pin 2, I15),
    /// under the request's deadline, at one instant for the whole call (§5.7):
    /// the wall clock, never behind the RSM's own clock (D5), so a row the
    /// planner already judged expired is never read back alive. `whole`: at an
    /// entry boundary ([`crate::rsm::store::EntryGate`]) — a call's rows, which
    /// must not show half of a batch; not the pages of a list, a scan that
    /// would hold apply for its whole length.
    async fn kv_read<T: Send + 'static>(
        &self,
        ctx: &ReqCtx,
        whole: bool,
        f: impl FnOnce(&dyn Reads, &str, i64) -> crate::rsm::store::Result<T> + Send + 'static,
    ) -> Result<T, KvFailure> {
        let store = self.store.clone();
        let tenant = ctx.tenant.clone();
        let wall = wall_micros();
        let task = tokio::task::spawn_blocking(move || {
            let _whole = whole.then(|| store.entry_gate().whole());
            store.read(|r| {
                let now = wall.max(r.last_now_us()?);
                f(r, &tenant, now)
            })
        });
        match tokio::time::timeout(ctx.deadline.remaining(), task).await {
            Ok(Ok(Ok(v))) => Ok(v),
            Ok(Ok(Err(e))) if e.retryable() => {
                Err(KvFailure::Rsm(RsmError::Retry { leader_hint: None }))
            }
            Ok(Ok(Err(e))) => Err(KvFailure::Rsm(RsmError::Internal(format!("kv read: {e}")))),
            Ok(Err(join)) => Err(KvFailure::Rsm(RsmError::Internal(format!(
                "kv read task: {join}"
            )))),
            Err(_) => Err(KvFailure::Rsm(RsmError::Timeout)),
        }
    }

    /// Test-only: keep apply from starting its next entry while the guard
    /// lives. What is planned and committed meanwhile lands LATE, which is
    /// what a leader without its quorum does to an entry.
    #[cfg(test)]
    pub(crate) fn hold_apply(&self) -> std::sync::RwLockReadGuard<'_, ()> {
        self.store.entry_gate().whole()
    }

    /// Test-only: `f` over this group's committed store.
    #[cfg(test)]
    pub(crate) fn with_store_for_test<T>(
        &self,
        f: impl FnOnce(&dyn crate::rsm::store::Reads) -> crate::rsm::store::Result<T>,
    ) -> T {
        use crate::rsm::store::Store;
        self.store.read(|r| f(r)).expect("read the store")
    }

    /// Test-only: returns once the store has the counters of every entry
    /// applied so far. An entry's counters are written after its answer, at
    /// the store's next commit: a test that reads them right away can miss
    /// some (red in CI, 2026-12-21 and 22). A durable point that covers the
    /// entry has written them all.
    #[cfg(test)]
    pub(crate) fn counters_written_for_test(&self) {
        use crate::rsm::store::TypedReads;
        use std::time::{Duration, Instant};
        let applied = self.with_store_for_test(|r| r.applied_index());
        let end = Instant::now() + Duration::from_secs(20);
        while self.with_store_for_test(|r| r.durable_index()) < applied {
            assert!(Instant::now() < end, "no durable point covers {applied}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Test-only: the raw row count of the two KV keyspaces, expired rows
    /// included — what the sweep is judged by.
    #[cfg(test)]
    pub(crate) fn kv_rows_physical(&self) -> (u64, u64) {
        use crate::rsm::store::Keyspace;
        self.store
            .read(|r| Ok((r.count(Keyspace::Kv)?, r.count(Keyspace::KvExpiry)?)))
            .expect("count kv rows")
    }
}
