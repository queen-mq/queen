//! A namespace move's calls to this group (`crate::rsm::moving`,
//! `PLAN_GROUPS_AND_MOVES.md` part 4): the reads a source answers, and the
//! commands a move plans here.
//!
//! Every read waits until this node has applied what the group had committed
//! when the read began, so a read that follows a freeze sees the frozen state
//! whichever member answers it.

use crate::rsm::batcher::{Command, Reply};
use crate::rsm::catalog::{CatalogCopy, TakeBackRow};
use crate::rsm::facade::{ReqCtx, RsmError};
use crate::rsm::moving::{
    self as mv, ImportAppend, MoveOp, MoveOut, MoveReq, OwnerRow, PartInfo, Survey,
};
use crate::rsm::owner::NsKey;
use crate::rsm::planner::catalog::{
    namespace_here_committed, owner_row_committed, CatalogCommand, CatalogOp,
};
use crate::rsm::qlog::set::QLogReader;
use crate::rsm::store::{Keyspace, Store, TypedReads};

use super::{reply_error, wall_micros, RaftFacade};

fn store_err(e: crate::rsm::store::StoreError) -> RsmError {
    RsmError::Internal(format!("store: {e}"))
}

impl RaftFacade {
    pub(super) async fn moving_impl(&self, ctx: ReqCtx, req: MoveReq) -> Result<MoveOut, RsmError> {
        if !self.cluster_allows(crate::rsm::effect::VERSION_10) {
            return Err(RsmError::Rejected {
                code: crate::rsm::planner::moving::NEEDS_VERSION_10.into(),
                message: format!(
                    "moves need cluster version 10 and this sub-cluster is at {}: a member still \
                     runs an older release",
                    self.cluster_version()
                ),
            });
        }
        match req {
            MoveReq::Write(op) => self.move_write(&ctx, op).await,
            MoveReq::Follow {
                tenant,
                namespace,
                move_id,
                copy,
            } => {
                self.lead_for_move(&ctx).await?;
                let k = NsKey::new(&tenant, &namespace);
                mv::follow(self.store.watches(), &move_id, copy, k);
                Ok(MoveOut::Following)
            }
            MoveReq::Unfollow { move_id } => {
                mv::unfollow(self.store.watches(), &move_id);
                Ok(MoveOut::Following)
            }
            MoveReq::Changes {
                tenant,
                namespace,
                move_id,
                max_rows,
                partitions,
                cut,
                got,
            } => {
                self.lead_for_move(&ctx).await?;
                let k = NsKey::new(&tenant, &namespace);
                let watches = self.store.watches().clone();
                let out = self
                    .store
                    .read(|r| {
                        let Some((mut at, left, answer)) =
                            mv::take_changes(&watches, &move_id, got, max_rows.max(1))
                        else {
                            return Ok(None);
                        };
                        // As the target of a cut holds them (`mv::Cut`).
                        let cut = mv::Cut::new(r, &cut)?;
                        if partitions {
                            for pid in mv::pids_of(r, &k)? {
                                at.push((
                                    Keyspace::Partitions.slot() as u8,
                                    crate::rsm::store::keys::pid_key(pid).to_vec(),
                                ));
                            }
                            for key in cut.counter_keys() {
                                at.push((Keyspace::Counters.slot() as u8, key.clone()));
                            }
                        }
                        let mut rows = mv::changed_rows(r, &k, at)?;
                        if !cut.is_empty() {
                            for row in &mut rows {
                                let ks = Keyspace::ALL.get(row.ks as usize).copied();
                                if let (Some(ks), Some(v)) = (ks, row.value.as_mut()) {
                                    if let std::borrow::Cow::Owned(c) = cut.row(ks, &row.key, v) {
                                        *v = serde_bytes::ByteBuf::from(c);
                                    }
                                }
                            }
                        }
                        Ok(Some((rows, left, answer)))
                    })
                    .map_err(store_err)?;
                match out {
                    Some((rows, left, answer)) => Ok(MoveOut::Changes { rows, left, answer }),
                    None => Err(RsmError::Rejected {
                        code: mv::CHANGES_LOST.into(),
                        message: format!(
                            "this node does not follow the changes of move {move_id:?}: its rows \
                             are copied again"
                        ),
                    }),
                }
            }
            MoveReq::Owner { tenant, namespace } => {
                self.lead_for_move(&ctx).await?;
                Ok(MoveOut::Owner(self.owner_row(&tenant, &namespace)?))
            }
            MoveReq::Living => {
                self.lead_for_move(&ctx).await?;
                let me = self.engine.place().group;
                let living = self.store.read(|r| mv::living_in(r, me));
                let rows = living.map_err(store_err)?.into_iter();
                Ok(MoveOut::Listed {
                    now_us: wall_micros(),
                    rows: rows
                        .map(|(k, row)| mv::ListedOwner {
                            tenant: k.tenant,
                            namespace: k.namespace,
                            row,
                        })
                        .collect(),
                })
            }
            MoveReq::Listed => {
                // Nothing moves here (one atomic load): no read of the store,
                // no read index. The watcher asks every second.
                if !self.engine.owners().any() {
                    return Ok(MoveOut::Listed {
                        now_us: wall_micros(),
                        rows: Vec::new(),
                    });
                }
                self.lead_for_move(&ctx).await?;
                let keys = self.store.read(|r| mv::listed_in(r)).map_err(store_err)?;
                let mut rows = Vec::with_capacity(keys.len());
                for (k, _) in keys {
                    if let Some(row) = self.owner_row(&k.tenant, &k.namespace)? {
                        rows.push(mv::ListedOwner {
                            tenant: k.tenant,
                            namespace: k.namespace,
                            row,
                        });
                    }
                }
                Ok(MoveOut::Listed {
                    now_us: wall_micros(),
                    rows,
                })
            }
            MoveReq::Survey {
                tenant, namespace, ..
            } => {
                self.lead_for_move(&ctx).await?;
                mv::asked(self.store.watches(), &tenant);
                let k = NsKey::new(&tenant, &namespace);
                // The owner row first, and between two entries: apply goes on
                // while the rest is read. The move takes the namespace at the
                // version after this one, and a namespace placed here raises
                // it in the entry that places it (`Planner::plan_place_here`).
                // So what is read below leaves that namespace out, or the
                // move's freeze is refused. Until 2026-12-23 the row was read
                // last.
                let owner = {
                    let _whole = self.store.entry_gate().whole();
                    self.owner_row(&tenant, &namespace)?
                };
                let mut s: Survey = self
                    .store
                    .read(|r| mv::survey(r, &k, &[]))
                    .map_err(store_err)?;
                s.owner = owner;
                s.now_us = wall_micros();
                Ok(MoveOut::Survey(s))
            }
            MoveReq::Rows {
                tenant,
                namespace,
                cursor,
                max_bytes,
                cut,
                ..
            } => {
                self.lead_for_move(&ctx).await?;
                mv::asked(self.store.watches(), &tenant);
                let k = NsKey::new(&tenant, &namespace);
                let (rows, next, applied_index) = self
                    .store
                    .read(|r| {
                        let cut = mv::Cut::new(r, &cut)?;
                        let (rows, next) = mv::page_rows(r, &k, &[], &cursor, max_bytes, &cut)?;
                        Ok((rows, next, r.applied_index()?))
                    })
                    .map_err(store_err)?;
                Ok(MoveOut::Rows {
                    rows,
                    next,
                    applied_index,
                })
            }
            MoveReq::Records {
                tenant,
                queue,
                pid,
                from,
                upto,
                max_bytes,
                ..
            } => {
                self.lead_for_move(&ctx).await?;
                mv::asked(self.store.watches(), &tenant);
                self.records(&tenant, &queue, pid, from, upto, max_bytes)
            }
            MoveReq::Digest {
                tenant,
                namespace,
                cut,
                ..
            } => {
                self.lead_for_move(&ctx).await?;
                let k = NsKey::new(&tenant, &namespace);
                let d = self
                    .store
                    .read(|r| mv::digest(r, &k, &[], &mv::Cut::new(r, &cut)?))
                    .map_err(store_err)?;
                Ok(MoveOut::Digest(d))
            }
            MoveReq::Floors { tenant, namespace } => {
                self.lead_for_move(&ctx).await?;
                let k = NsKey::new(&tenant, &namespace);
                let floors = self.store.read(|r| mv::floors(r, &k)).map_err(store_err)?;
                Ok(MoveOut::Floors(floors))
            }
            MoveReq::Names {
                tenant,
                namespaces,
                after,
                limit,
            } => {
                self.lead_for_move(&ctx).await?;
                self.names(&tenant, &namespaces, &after, limit)
            }
            MoveReq::Directory {
                tenant,
                after,
                limit,
            } => {
                self.lead_for_move(&ctx).await?;
                self.directory(&tenant, &after, limit)
            }
            MoveReq::PlacedIn { group } => {
                self.lead_for_move(&ctx).await?;
                // By any row that says so, also one in the copy of a home that
                // moves or has moved: while a home goes from one group to
                // another, neither says that it has it. A row can be old then.
                // A namespace leaves `group` by a move alone, and the group
                // checks the moves after this.
                let said = self.store.read(|r| mv::living_in(r, group));
                let mut rows = Vec::new();
                for (k, row) in said.map_err(store_err)? {
                    if !k.namespace.is_empty() && !row.guarded() {
                        rows.push(mv::ListedOwner {
                            tenant: k.tenant,
                            namespace: k.namespace,
                            row,
                        });
                    }
                }
                Ok(MoveOut::Listed {
                    now_us: wall_micros(),
                    rows,
                })
            }
            MoveReq::StillHere { first } => {
                self.lead_for_move(&ctx).await?;
                let place = self.engine.place();
                let here = self.store.read(|r| mv::still_here(r, &place));
                let here = here.map_err(store_err)?;
                Ok(MoveOut::StillHere {
                    total: here.len(),
                    first: here
                        .into_iter()
                        .take(first)
                        .map(|k| (k.tenant, k.namespace))
                        .collect(),
                })
            }
        }
    }

    /// A page of what this group has of `namespaces` ([`mv::names_in`]).
    /// Refused when one of them is not here: what a group still keeps of a
    /// namespace that left says nothing about it. Apply waits while the page
    /// is read, so no namespace leaves in the middle of it.
    fn names(
        &self,
        tenant: &str,
        namespaces: &[String],
        after: &str,
        limit: usize,
    ) -> Result<MoveOut, RsmError> {
        let me = self.engine.place().group;
        let _whole = self.store.entry_gate().whole();
        for ns in namespaces {
            let here = self.owner_row(tenant, ns)?.map(|o| o.here(me));
            if !matches!(
                here,
                Some(mv::Here::Active | mv::Here::Frozen { .. } | mv::Here::Arriving { .. })
            ) {
                return Err(RsmError::Rejected {
                    code: crate::rsm::planner::moving::MOVE_NOT_HERE.into(),
                    message: format!("namespace {ns:?} does not live in sub-cluster {me}"),
                });
            }
        }
        let (names, next) = self
            .store
            .read(|r| mv::names_in(r, tenant, namespaces, after, limit))
            .map_err(store_err)?;
        Ok(MoveOut::Names { names, next })
    }

    /// A page of `tenant`'s directory ([`mv::directory_in`]), while it is put
    /// right: the tenant's home is here, and this group is held after a restore,
    /// or the home does not serve yet ([`OwnerRow::has_old_directory`]). A home
    /// that does not serve gives no name out, so no row of it is that of a queue
    /// being made. In another home of a restored group one can be: another
    /// member of the group, checked already, may have led it until a moment ago.
    /// This one gives no name out while it is held, so no row written since it
    /// leads is one.
    fn directory(&self, tenant: &str, after: &str, limit: usize) -> Result<MoveOut, RsmError> {
        let place = self.engine.place();
        let owners = self.engine.owners();
        // By the leader's clock, which stamps the rows too.
        let began = &self.engine.term_start_us;
        let began = began.load(std::sync::atomic::Ordering::Acquire);
        let lately = self.engine.now_us() - mv::MAKING_US;
        let (held, (rows, next)) = self
            .store
            .read(|r| {
                let home = owner_row_committed(r, tenant, crate::namespaces::DEFAULT)?;
                let old = home.is_some_and(|o| o.has_old_directory());
                let fresh = |at: i64| !old && (lately..=began).contains(&at);
                let held = old
                    || (owners.held()
                        && namespace_here_committed(r, &place, tenant, "", None)?.is_ok());
                let page = match held {
                    true => mv::directory_in(r, tenant, after, limit, &fresh)?,
                    false => (Vec::new(), None),
                };
                Ok((held, page))
            })
            .map_err(store_err)?;
        Ok(MoveOut::Directory { held, rows, next })
    }

    /// The owner row of `namespace` of `tenant` here, committed.
    pub(super) fn owner_row(
        &self,
        tenant: &str,
        namespace: &str,
    ) -> Result<Option<OwnerRow>, RsmError> {
        let key = crate::namespaces::namespace_key(namespace);
        let row = self
            .store
            .read(|r| r.kv(tenant, crate::namespaces::CATALOG_KV_NS, &key))
            .map_err(store_err)?;
        Ok(row
            .and_then(|r| serde_json::from_slice::<serde_json::Value>(&r.value).ok())
            .as_ref()
            .and_then(OwnerRow::from_json))
    }

    /// [`crate::rsm::facade::Rsm::wait_for_take_backs`].
    ///
    /// Without it a node that comes back from a loss everybody took for good
    /// served, until the catalog had answered it, what another sub-cluster
    /// serves by now.
    pub(super) fn wait_for_take_backs_impl(&self, copy: &CatalogCopy) {
        let me = self.engine.place().group;
        let living = match self.store.read(|r| mv::living_in(r, me)) {
            Ok(living) => living,
            Err(e) => {
                tracing::error!(target: "rsm", group = me, error = %e, "take-back: the namespaces of this sub-cluster could not be read at the start");
                return;
            }
        };
        let waits: Vec<NsKey> = living
            .into_iter()
            .filter(|(k, row)| copy.may_be_taken_back(me, &k.tenant, &k.namespace, row))
            .map(|(k, _)| k)
            .collect();
        if waits.is_empty() {
            return;
        }
        tracing::info!(target: "rsm", group = me, namespaces = waits.len(), "take-back: namespaces that came here by a move are served once the catalog has said that their earlier sub-cluster did not take them back");
        self.engine.owners().set_unconfirmed(waits);
    }

    /// [`crate::rsm::facade::Rsm::take_backs_left`]. A store that does not
    /// answer releases nothing.
    pub(super) fn take_backs_left_impl(&self, copy: &CatalogCopy) -> Vec<TakeBackRow> {
        let place = self.engine.place();
        let me = place.group;
        let left = self.store.read(|r| {
            let mut left = Vec::new();
            let of_me = copy.take_backs.values().filter(|t| t.from == me);
            for t in of_me.filter(|t| copy.shuts_out(t)) {
                let row = owner_row_committed(r, &t.tenant, &t.namespace)?;
                let here = match &row {
                    Some(_) => !t.obeyed(row.as_ref()),
                    // No row, as in a sub-cluster that comes back empty: it is
                    // here only as the tenant's home, or as a part of it.
                    None => {
                        namespace_here_committed(r, &place, &t.tenant, &t.namespace, None)?.is_ok()
                    }
                };
                if here {
                    left.push(t.clone());
                }
            }
            Ok(left)
        });
        match left {
            Ok(left) => {
                let waits = left.iter().map(|t| NsKey::new(&t.tenant, &t.namespace));
                self.engine.owners().set_unconfirmed(waits);
                left
            }
            Err(e) => {
                tracing::error!(target: "rsm", group = me, error = %e, "take-back: the owner rows of this sub-cluster could not be read; again at the next report");
                Vec::new()
            }
        }
    }

    /// A command of the move, planned here; the index it applied at.
    async fn move_write(&self, ctx: &ReqCtx, op: MoveOp) -> Result<MoveOut, RsmError> {
        let cmd = Command::Catalog(CatalogCommand {
            request_id: ctx.request_id,
            tenant: ctx.tenant.clone(),
            op: CatalogOp::Move(op),
        });
        match self.submit(ctx, cmd).await? {
            Reply::Done { at, .. } => Ok(MoveOut::Written {
                index: at.map(|a| a.index).unwrap_or(0),
            }),
            other => Err(reply_error(other)),
        }
    }

    /// Every read of a move is the group's leader's: the node that answers a
    /// follow keeps what it follows in memory, and a member that does not
    /// lead answers `retry` (a remote handle then asks the next member)
    /// rather than a read index through another node.
    async fn lead_for_move(&self, ctx: &ReqCtx) -> Result<(), RsmError> {
        use crate::rsm::facade::Rsm;
        if !self.leads(&ctx.tenant) {
            return Err(RsmError::Retry {
                leader_hint: self.leader_node(&ctx.tenant).map(|n| n.to_string()),
            });
        }
        self.linearizable(ctx).await
    }

    /// Message records of partition `pid` of `tenant`/`queue` from `from` up
    /// to `upto`, whole records only, at most about `max_bytes` of them.
    fn records(
        &self,
        tenant: &str,
        queue: &str,
        pid: u64,
        from: u64,
        upto: u64,
        max_bytes: usize,
    ) -> Result<MoveOut, RsmError> {
        let part = self
            .store
            .read(|r| r.partition(pid))
            .map_err(store_err)?
            .ok_or_else(|| RsmError::Rejected {
                code: "unknown_partition".into(),
                message: format!("partition {pid} is not here"),
            })?;
        let bucket = crate::rsm::planner::bucket_of(tenant, queue, &part.partition);
        let qid = QLogReader::queue_id_of(tenant, queue);
        let mut off = from.max(part.log_start);
        let last = (part.last_offset.max(-1) + 1) as u64;
        let upto = upto.min(last.saturating_sub(1));
        let mut appends: Vec<ImportAppend> = Vec::new();
        let mut bytes = 0usize;
        while off <= upto && last > 0 {
            let rec = self
                .reader
                .read_owned(qid, pid, off)
                .map_err(|e| RsmError::Internal(format!("queue log read: {e}")))?;
            let Some(rec) = rec else {
                // A gap: retention took it since the copy began. Nothing below
                // the partition's start is wanted.
                return Err(RsmError::Rejected {
                    code: "records_gone".into(),
                    message: format!(
                        "partition {pid}: offset {off} is not in its queue log any more"
                    ),
                });
            };
            if rec.count == 0 || rec.base_offset > off {
                return Err(RsmError::Internal(format!(
                    "partition {pid}: the record at {off} starts at {}",
                    rec.base_offset
                )));
            }
            off = rec.base_offset + u64::from(rec.count);
            bytes += rec.payload.len() + rec.hashes.len() + 48;
            appends.push(ImportAppend {
                pid,
                bucket,
                base_offset: rec.base_offset,
                count: rec.count,
                created_at_us: rec.created_at_us,
                hashes: rec.hashes,
                blob: rec.payload,
            });
            if bytes >= max_bytes {
                break;
            }
        }
        let next = (off <= upto).then_some(off);
        let (partition_row, queue_row) = self
            .store
            .read(|r| {
                use crate::rsm::store::{keys, Keyspace, Reads};
                let p = r
                    .get_raw(Keyspace::Partitions, &keys::pid_key(pid))?
                    .map(<[u8]>::to_vec)
                    .unwrap_or_default();
                let q = r
                    .get_raw(Keyspace::Queues, &keys::queues(tenant, queue))?
                    .map(<[u8]>::to_vec);
                Ok((p, q))
            })
            .map_err(store_err)?;
        Ok(MoveOut::Records {
            appends,
            next,
            log_start: part.log_start,
            partition_row: serde_bytes::ByteBuf::from(partition_row),
            queue_row: queue_row.map(serde_bytes::ByteBuf::from),
        })
    }
}

/// [`PartInfo`] is what a survey says; re-exported for the driver's tests.
pub type Part = PartInfo;
