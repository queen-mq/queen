//! Push — the port of `003_log_push.sql` (`log_push_one_v1` /
//! `log_push_multi_v1`).
//!
//! Probe then allocate. A duplicate carries the ORIGINAL offset (the min over
//! the dedup window) and contributes nothing to the append; the survivors get
//! one gapless run. Offsets are gapless and `created_at` is strictly monotone
//! per partition (`max(now, last_created_at + 1)`, PUSHSER) so every timestamp
//! walk downstream — retention, a group's subscription seeding — holds.
//!
//! Divergence from the SQL shape, not its behaviour (the same note pgless
//! carried): `log_push_one_v1` answers `duplicate` for a whole segment and
//! leaves fusion.rs to repack the survivors into a second call. Here the window
//! is an exact store index, so the split happens once — and O20 keeps the split
//! on the RECEIVER: it pre-packs one frame per message, and the survivors'
//! frames are CONCATENATED into the append blob, never repacked here. One
//! exception: a frame in clear for a queue that encrypts
//! ([`Planner::encrypted_frame`]). A dead letter in clear likewise
//! ([`Planner::encrypt_dead_letters`]).

use crate::frames::{pack_frames, unpack_frames_ref, FrameIn, FLAG_ENCRYPTED, FLAG_LINK};
use crate::rsm::effect::{cluster_allows, Effect, Pid, QueueConfig, VERSION_7};
use crate::rsm::entry::{Outcome, PushOutcome, PushVerdict};

use super::{Overlay, Plan, Planned, Planner, PushCommand, Refusal, SEC_US};
use crate::rsm::store::Reads;

impl<'a, R: Reads + ?Sized> Planner<'a, R> {
    /// Plan a push of one partition (003).
    pub fn plan_push(&self, ov: &mut Overlay, cmd: &PushCommand) -> Planned {
        self.plan_push_known(ov, cmd, None)
    }

    /// [`Planner::plan_push`] with the partition's live pid when the caller
    /// resolved it already (the lanes' router, from the same committed state
    /// and in-flight catalog): the name is not looked up again.
    pub fn plan_push_known(
        &self,
        ov: &mut Overlay,
        cmd: &PushCommand,
        known_pid: Option<Pid>,
    ) -> Planned {
        self.plan_push_inner(ov, cmd, known_pid, true)
    }

    /// [`Planner::plan_push_known`]; `route`: whether the queue's readers
    /// take links of what this push appends (`planner::route`). A route's own
    /// append into a reader passes `false`: the route goes on to that
    /// reader's readers itself, with the original messages.
    pub(super) fn plan_push_inner(
        &self,
        ov: &mut Overlay,
        cmd: &PushCommand,
        known_pid: Option<Pid>,
        route: bool,
    ) -> Planned {
        if cmd.items.is_empty() {
            // Nothing to do and nothing to answer beyond an empty verdict list.
            return Ok(Plan::Empty(Outcome::Push(PushOutcome::default())));
        }
        // The partition's keys (and the queue's, on first contact) must fit
        // the store: in apply a longer key stops every node (keycheck). The
        // receiver budgets the names; this also catches a name whose 0x00
        // bytes the store writes twice, and a command a follower prepared.
        let max = self.reads().max_key_len();
        let len = super::keycheck::partition_keys_len(&cmd.tenant, &cmd.queue, &cmd.partition);
        if len > max {
            return Err(super::Refusal::client(
                "name_too_long",
                format!(
                    "queue {} B with partition {} B makes a {len} B store key, the limit is {max} B",
                    cmd.queue.len(),
                    cmd.partition.len()
                ),
            ));
        }
        // A partition a step across namespaces holds (`cross.rs`: the
        // partitions its part pushes to) takes no other append until that
        // step finishes here, as a held key takes no write: the facade
        // retries, the hold lasts a few commits. Unheld, an append landed
        // between the step's finishes in its two groups, after a transaction
        // its caller had seen answered: a write cycle in real time (Jepsen
        // mv-logtxn-step, 2026-12-20, G0-realtime). A route's own append
        // (`route == false`) follows the push it comes from; the step that
        // finishes here appends to its own.
        if route {
            if let Some(step) = self.cross_part_hold(ov, &cmd.tenant, &cmd.queue, &cmd.partition)? {
                if !self.is_finishing(&step) {
                    return Err(super::Refusal::retry(
                        "unavailable",
                        format!(
                            "partition {} of queue {} is held by step {step} across namespaces \
                             until it finishes",
                            cmd.partition, cmd.queue
                        ),
                    ));
                }
            }
        }

        // D4: not into a queue this leader is deleting (`deleting.rs`).
        self.check_not_deleting(&cmd.tenant, &cmd.queue)?;

        // Resolve the queue, remembering whether it must be created (003 first
        // contact provisions the queue and the partition).
        let existing_cfg = self.queue_cfg(ov, &cmd.tenant, &cmd.queue)?;
        let create_queue = existing_cfg.is_none();
        let cfg: QueueConfig = match &existing_cfg {
            Some(c) => c.clone(),
            None => {
                // The namespace fence (`catalog.rs`): a first contact makes a
                // queue in the default namespace only, in the default group.
                self.admit_implicit_queue(ov, &cmd.tenant, &cmd.queue)?;
                let mut c = cmd.create_cfg.clone();
                // A queue's label is its namespace: never one that is not
                // active here (`planner/moving.rs`).
                c.namespace = self.first_contact_label(ov, &cmd.tenant, c.namespace.as_deref())?;
                // The planner stamps the creation time (D5); the receiver only
                // minted the id.
                c.created_at_us = self.now_us;
                // An implicit creation never makes a reader.
                c.route = None;
                c
            }
        };
        // A reading queue takes only what its sources route to it.
        let links = super::route::all_links(&cmd.items);
        if cfg.is_reader() && !links {
            let from: Vec<&str> = cfg
                .route()
                .map(|r| r.sources.iter().map(|s| s.queue.as_str()).collect())
                .unwrap_or_default();
            return Err(super::Refusal::client(
                "reading_queue",
                format!(
                    "{} reads {}: push to {}",
                    crate::rsm::route::shown_name(&cmd.queue),
                    from.join(", "),
                    from.first().copied().unwrap_or("its sources")
                ),
            ));
        }

        // Resolve the partition. Only an existing partition can hold a
        // duplicate — a fresh one has no dedup rows — so the probe runs only
        // then, and an all-duplicate push therefore never created anything.
        let existing_pid = match known_pid {
            Some(pid) if !ov.is_gone(pid) => {
                debug_assert_eq!(
                    self.pid_of(ov, &cmd.tenant, &cmd.queue, &cmd.partition)?,
                    Some(pid),
                    "the router's pid is the planner's"
                );
                Some(pid)
            }
            // D2: a partition is created only under a name no delete is
            // still sweeping (`deleting.rs`).
            _ => self.pid_or_free_name(ov, &cmd.tenant, &cmd.queue, &cmd.partition)?,
        };

        let (pid, part_last_offset, part_last_created): (Pid, i64, i64) = match existing_pid {
            Some(pid) => {
                let part = self
                    .partition(ov, pid)?
                    .ok_or_else(|| super::Refusal::retry("unavailable", "partition vanished"))?;
                (pid, part.last_offset, part.last_created_at_us)
            }
            None => {
                // A partition created here: its creation stamp is a FLOOR for
                // the first segment, so `last_created` starts one µs below
                // `now` and the first frame stamps exactly `now`
                // (PartitionRow::new).
                (ov.peek_pid(), -1, self.now_us - 1)
            }
        };

        // ---- dedup verdicts (input order), only against an existing partition.
        let mut verdicts: Vec<Option<PushVerdict>> = vec![None; cmd.items.len()];
        if existing_pid.is_some() && cfg.dedup_window_seconds > 0 {
            let floor = self
                .now_us
                .saturating_sub(cfg.dedup_window_seconds as i64 * SEC_US);
            // The dedup front (PERF-B), seeded for this partition on first
            // touch, lets the per-hash probes skip the committed read for the
            // hashes it proves absent; B31: it is consulted for every item
            // under one lock.
            let found = self.dedup_probe_many(ov, pid, &cmd.items, floor)?;
            for (i, off) in found.into_iter().enumerate() {
                if let Some(off) = off {
                    verdicts[i] = Some(PushVerdict::Duplicate { pid, offset: off });
                }
            }
        }

        let survivors: Vec<usize> = (0..cmd.items.len())
            .filter(|i| verdicts[*i].is_none())
            .collect();

        if survivors.is_empty() {
            // Every frame was a duplicate: no effect, nothing created, answered
            // at once and not logged (§5.4). The verdicts are read back exactly
            // on a retry, so recording the id would only make cost follow the
            // push-retry rate (G-3).
            let items = verdicts.into_iter().map(|v| v.unwrap()).collect();
            return Ok(Plan::Empty(Outcome::Push(PushOutcome {
                items,
                compact: false,
            })));
        }

        let base = (part_last_offset + 1) as u64;
        let created_at = self.now_us.max(part_last_created + 1);

        // 2026-12-18: room in the dedup front for the survivors' hashes, taken
        // before anything is planned. A front at its cap used to take them
        // anyway and send the partition to whole-window scans for every later
        // push (VM run, `segment` mode, 600k msg/s: after ~25 min the leader
        // read 15 GB in 6 minutes and pushes fell to 0/s); now this push is
        // refused (`429` + `Retry-After`), nothing of it runs, and the
        // partition keeps its filter ([`crate::rsm::dedup::DedupFront::reserve`]).
        let fronted =
            self.front().enabled() && cfg.dedup_window_seconds > 0 && !super::is_placeholder(pid);
        if fronted {
            let floor = self
                .now_us
                .saturating_sub(cfg.dedup_window_seconds as i64 * SEC_US);
            if !self.front().reserve(
                pid,
                survivors.len(),
                created_at,
                floor,
                existing_pid.is_none(),
            ) {
                return Err(super::Refusal::overloaded(format!(
                    "the dedup filter is full: no room for the {} new message ids of this push \
                     to {}/{}; retry after older messages leave the dedup window",
                    survivors.len(),
                    cmd.queue,
                    cmd.partition
                )));
            }
        }

        // ---- assemble the append: survivors' frames concatenated (O20), their
        // hashes concatenated in frame order (16 B each, the codec asserts the
        // stride).
        // Pre-sized: growing the blob frame by frame reallocated and copied it
        // ~7 times per 100-frame push (realloc + growth were ~35% of planner
        // CPU in a 200k profile).
        let blob_len: usize = survivors.iter().map(|&i| cmd.items[i].frame.len()).sum();
        let mut blob: Vec<u8> = Vec::with_capacity(blob_len);
        let mut hashes: Vec<u8> = Vec::with_capacity(survivors.len() * 16);
        for &i in &survivors {
            let item = &cmd.items[i];
            let encrypted = self.encrypted_frame(cfg.encryption_enabled, &item.frame);
            blob.extend_from_slice(encrypted.as_deref().unwrap_or(&item.frame));
            hashes.extend_from_slice(&item.hash);
        }

        // §5.1 413: a single command whose planned size exceeds
        // `QUEEN_RAFT_ENTRY_MAX_BYTES`. The blob and the hashes dominate; the
        // header and the verdicts are bounded by the item count.
        let planned = blob.len() + hashes.len() + cmd.items.len() * 32 + 256;
        if planned > self.cfg.entry_max_bytes {
            return Err(super::Refusal::client(
                "too_large",
                format!(
                    "planned push of {planned} B exceeds QUEEN_RAFT_ENTRY_MAX_BYTES ({})",
                    self.cfg.entry_max_bytes
                ),
            ));
        }

        let bucket = super::bucket_of(&cmd.tenant, &cmd.queue, &cmd.partition);
        let count = survivors.len() as u32;

        let mut effects: Vec<Effect> = Vec::with_capacity(3);
        if create_queue {
            effects.push(Effect::QueueUpsert {
                tenant: cmd.tenant.clone(),
                queue: cmd.queue.clone(),
                cfg: cfg.clone(),
            });
        }
        if existing_pid.is_none() {
            // Apply builds the row with `PartitionRow::new`, which sets
            // `last_created = created_at - 1`; that is why the first push above
            // stamped exactly `now`.
            effects.push(Effect::PartitionCreate {
                pid,
                uuid: crate::util::uuidv7_bytes(),
                tenant: cmd.tenant.clone(),
                queue: cmd.queue.clone(),
                partition: cmd.partition.clone(),
                created_at_us: self.now_us,
            });
        }
        effects.push(Effect::Append {
            pid,
            bucket,
            base_offset: base,
            count,
            created_at_us: created_at,
            hashes,
            blob,
        });

        for (k, &i) in survivors.iter().enumerate() {
            verdicts[i] = Some(PushVerdict::Created {
                pid,
                offset: base + k as u64,
                created_at_us: created_at,
            });
        }
        let items = verdicts.into_iter().map(|v| v.unwrap()).collect();

        // Fold the command's effects so a later command in the cycle sees the
        // new partition, the new tail and the new dedup occurrences (§7.2).
        ov.apply_effects(&effects);

        // Keep the dedup front (PERF-B) a superset of the committed index it
        // fronts: a partition minted here is born seeded, and every planned
        // survivor's hash is recorded at plan time (before it commits). Only for
        // a queue that actually dedups. Not a partition a group created this
        // cycle: its id is a placeholder until the entry is numbered, and the
        // front's entries belong to real ids (its first push after it commits
        // seeds it from committed state, which is sound).
        if fronted {
            if existing_pid.is_none() {
                self.front().note_created(pid);
            }
            let floor = self
                .now_us
                .saturating_sub(cfg.dedup_window_seconds as i64 * SEC_US);
            self.front().insert_many(
                pid,
                survivors
                    .iter()
                    .enumerate()
                    .map(|(k, &i)| (&cmd.items[i].hash, base + k as u64)),
                base,
                created_at,
                floor,
                true,
            );
        }
        // Links into an ordinary queue (a transaction's `link`): it holds them,
        // and its sources' retention waits for it (route.rs).
        if links && !cfg.is_reader() {
            let holders = self.holder_upserts(ov, &cmd.tenant, &cmd.queue, cmd, &survivors)?;
            if !holders.is_empty() {
                ov.apply_effects(&holders);
                effects.extend(holders);
            }
        }
        // The queue's readers take links of what it appended (route.rs).
        if route && cfg.has_readers() {
            let messages = self.routed_of(cmd, pid, base, &survivors, true);
            let routed =
                self.plan_routes(ov, &cmd.tenant, &cmd.queue, &cmd.partition, &cfg, messages)?;
            effects.extend(routed);
        }

        // Version 7 writes the verdicts as runs (one for this push's created
        // messages) where that is smaller, and only once every member reads it
        // (D20).
        let runs = cluster_allows(self.cluster_version()?, VERSION_7);
        Ok(Plan::logged(
            effects,
            Outcome::Push(PushOutcome::planned(items, runs)),
        ))
    }

    /// `frame`, one message's, with its payload encrypted: what a queue that
    /// encrypts (`encrypts`) stores of a frame that came in clear. `None`: the
    /// frame is stored as it came. It is encrypted, as a receiver sends it, or
    /// a link, which holds an address and no payload, or this node has no key.
    ///
    /// A frame comes in clear from a node that has not applied yet that the
    /// queue encrypts, from a stream's sink, and from a timer scheduled before
    /// the queue encrypted. Until 2026-12-23 its payload was stored in clear.
    /// It is encrypted here and not refused: a node without the key would send
    /// it in clear for ever, and a timer has nobody to send it again.
    pub(super) fn encrypted_frame(&self, encrypts: bool, frame: &[u8]) -> Option<Vec<u8>> {
        if !encrypts || frame.get(4)? & (FLAG_ENCRYPTED | FLAG_LINK) != 0 {
            return None;
        }
        let frames = unpack_frames_ref(frame)?;
        let f = frames.first()?;
        let payload = self.cfg.encryption.encrypt(f.payload)?;
        Some(pack_frames(&[FrameIn {
            message_id: f.message_id,
            txn: f.txn,
            trace_id: f.trace_id,
            producer_sub: f.producer_sub,
            payload: &payload,
            encrypted: true,
            headers: f.headers,
            link: None,
        }]))
    }

    /// The dead letters among `effects`, each kept as its queue keeps its
    /// messages: one that is in clear is encrypted when the queue encrypts now
    /// ([`Planner::encrypts`]). It is a third longer then: the caller measures
    /// what it logs after this.
    ///
    /// A receiver files a message as it is stored. One is in clear when it was
    /// stored before its queue encrypted, or when a node of an older release
    /// took the ack: until 2026-12-30 a node decrypted what it filed, and the
    /// text went in clear into the raft log and the dead-letter table of every
    /// node. An empty payload stays: the body was not kept.
    pub(super) fn encrypt_dead_letters(
        &self,
        ov: &Overlay,
        effects: &mut [Effect],
    ) -> Result<(), Refusal> {
        let key = &self.cfg.encryption;
        if !key.is_enabled() {
            return Ok(());
        }
        // The dead letters of one queue come together: one look for them all.
        let mut last: Option<(String, String, bool)> = None;
        for e in effects {
            let Effect::DlqInsert {
                tenant,
                queue,
                payload,
                ..
            } = e
            else {
                continue;
            };
            let known = last
                .as_ref()
                .filter(|(t, q, _)| t == tenant && q == queue)
                .map(|(_, _, encrypts)| *encrypts);
            let encrypts = match known {
                Some(encrypts) => encrypts,
                None => {
                    let encrypts = self.encrypts(ov, tenant, queue)?;
                    last = Some((tenant.clone(), queue.clone(), encrypts));
                    encrypts
                }
            };
            if encrypts {
                *payload = key.encrypt_once(std::mem::take(payload));
            }
        }
        Ok(())
    }
}
