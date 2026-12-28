//! ApiVersions, Metadata, FindCoordinator, InitProducerId.
//!
//! The cluster a client sees is the raft cluster: every voter is a broker, the
//! raft leader leads every partition and coordinates every group, and every
//! voter is a replica in sync (an acknowledged write is on a majority).

use std::sync::atomic::Ordering;
use std::sync::Arc;

use bytes::Bytes;
use kafka_protocol::messages::api_versions_response::ApiVersion;
use kafka_protocol::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use kafka_protocol::messages::{
    ApiKey, ApiVersionsResponse, BrokerId, FindCoordinatorRequest, FindCoordinatorResponse,
    InitProducerIdRequest, InitProducerIdResponse, MetadataRequest, MetadataResponse, ProducerId,
    TopicName,
};

use super::s;
use crate::conn::{encode, Conn};
use crate::errors::*;
use crate::server::Ctx;
use crate::topics::{now_ms, valid_topic_name};
use crate::versions::ADVERTISED;

pub const CLUSTER_ID: &str = "queen";

/// Topics one Metadata request may create on first use. The rest are
/// answered LEADER_NOT_AVAILABLE, which every client retries: the next
/// request creates the next ones.
const MAX_AUTO_CREATES: usize = 16;

/// ApiVersions. A version this side does not know is answered in v0 with
/// UNSUPPORTED_VERSION and the table, so the client retries with one it does
/// (KIP-511).
pub fn api_versions(version: i16, correlation: i32) -> Option<Bytes> {
    let known = (0..=3).contains(&version);
    let resp = ApiVersionsResponse::default()
        .with_error_code(if known { NONE } else { UNSUPPORTED_VERSION })
        .with_api_keys(
            ADVERTISED
                .iter()
                .map(|a| {
                    ApiVersion::default()
                        .with_api_key(a.key as i16)
                        .with_min_version(a.min)
                        .with_max_version(a.max)
                })
                .collect(),
        );
    encode(
        ApiKey::ApiVersions,
        if known { version } else { 0 },
        correlation,
        &resp,
    )
}

/// `None` ends the connection: every topic was asked for and nobody can say
/// which they are. An answer has no error for that, and one without them reads
/// as "those topics are deleted". A client asks again when its connection ends.
pub async fn metadata(
    ctx: &Arc<Ctx>,
    conn: &Conn,
    req: MetadataRequest,
    version: i16,
) -> Option<MetadataResponse> {
    let view = ctx.broker.cluster();
    let bearer = conn.bearer.as_deref();
    let brokers = view
        .nodes
        .iter()
        .map(|n| {
            MetadataResponseBroker::default()
                .with_node_id(BrokerId(n.id))
                .with_host(s(n.host.clone()))
                .with_port(n.port)
        })
        .collect();
    let controller = view.leader.unwrap_or(-1);
    let resp = MetadataResponse::default()
        .with_brokers(brokers)
        .with_cluster_id(Some(s(CLUSTER_ID)))
        .with_controller_id(BrokerId(controller));

    // v0: an empty list is every topic; v1+: null is every topic. A name
    // asked twice is answered once.
    let requested: Option<Vec<String>> = match req.topics {
        None => None,
        Some(t) if t.is_empty() && version == 0 => None,
        Some(t) => {
            let mut seen = std::collections::HashSet::new();
            Some(
                t.into_iter()
                    .filter_map(|t| t.name.map(|n| n.0.to_string()))
                    .filter(|n| seen.insert(n.clone()))
                    .collect(),
            )
        }
    };
    let allow_create = ctx.cfg.auto_create && (version < 4 || req.allow_auto_topic_creation);

    let names: Vec<&str> = requested.iter().flatten().map(String::as_str).collect();
    let snap = match ctx.topics.covering(bearer, names).await {
        Ok(s) => s,
        Err(e) => {
            tracing::warn!(target: "kafka", error = %e, "cannot list the topics");
            // A caller that may read no topic has none; for any other error see
            // above.
            if requested.is_none() && of_call(&e) != TOPIC_AUTHORIZATION_FAILED {
                return None;
            }
            let topics = requested
                .unwrap_or_default()
                .into_iter()
                .map(|n| {
                    MetadataResponseTopic::default()
                        .with_name(Some(TopicName(s(n))))
                        .with_error_code(LEADER_NOT_AVAILABLE)
                })
                .collect();
            return Some(resp.with_topics(topics));
        }
    };

    let partitions = |width: i32, sc: usize| -> Vec<MetadataResponsePartition> {
        let leader = view.sub_cluster_leader(sc).unwrap_or(-1);
        let replicas: Vec<BrokerId> = view
            .sub_cluster_replicas(sc)
            .into_iter()
            .map(BrokerId)
            .collect();
        (0..width)
            .map(|i| {
                MetadataResponsePartition::default()
                    .with_error_code(if leader < 0 {
                        LEADER_NOT_AVAILABLE
                    } else {
                        NONE
                    })
                    .with_partition_index(i)
                    .with_leader_id(BrokerId(leader))
                    .with_leader_epoch(0)
                    .with_replica_nodes(replicas.clone())
                    .with_isr_nodes(replicas.clone())
            })
            .collect()
    };
    let topic = |name: &str, error: i16, width: i32, sc: usize| {
        MetadataResponseTopic::default()
            .with_name(Some(TopicName(s(name))))
            .with_error_code(error)
            .with_partitions(if error == NONE {
                partitions(width, sc)
            } else {
                Vec::new()
            })
    };

    // One answer lists at most QUEEN_KAFKA_METADATA_MAX_PARTITIONS
    // partitions: every topic of the default width is 1,024 of them, and an
    // all-topics answer would otherwise grow with every queue of the tenant.
    // The topics past it are answered with an error and no partitions; asked
    // for by name, a few at a time, they are answered in full.
    let cap = crate::config::metadata_max_partitions();
    let mut listed = 0usize;
    let mut fits = |width: i32| {
        let width = width.max(0) as usize;
        if listed + width > cap {
            false
        } else {
            listed += width;
            true
        }
    };
    let mut topics = Vec::new();
    match requested {
        None if snap.unseen => {
            tracing::warn!(target: "kafka", "cannot list every topic: a part of the queue list is missing");
            return None;
        }
        None => {
            let mut names: Vec<(&String, &i32)> = snap.widths.iter().collect();
            names.sort();
            for (name, width) in names {
                let sc = snap.sub_cluster(name);
                if fits(*width) {
                    topics.push(topic(name, NONE, *width, sc));
                } else {
                    topics.push(topic(name, POLICY_VIOLATION, 0, sc));
                }
            }
        }
        Some(names) => {
            let mut created = false;
            let mut creates = 0usize;
            for name in names {
                if !valid_topic_name(&name) {
                    topics.push(topic(&name, INVALID_TOPIC_EXCEPTION, 0, 0));
                } else if let Some(w) = snap.widths.get(&name) {
                    let sc = snap.sub_cluster(&name);
                    if fits(*w) {
                        topics.push(topic(&name, NONE, *w, sc));
                    } else {
                        topics.push(topic(&name, POLICY_VIOLATION, 0, sc));
                    }
                } else if snap.incomplete {
                    // It may be in the part that the list lacks.
                    topics.push(topic(&name, LEADER_NOT_AVAILABLE, 0, 0));
                } else if allow_create && creates >= MAX_AUTO_CREATES {
                    topics.push(topic(&name, LEADER_NOT_AVAILABLE, 0, 0));
                } else if allow_create {
                    creates += 1;
                    let (target_ns, target_sc) = if ctx.cfg.buckets > 0 {
                        match ctx
                            .broker
                            .place_topic_namespace(
                                bearer.map(str::to_string),
                                name.clone(),
                                ctx.cfg.buckets,
                            )
                            .await
                        {
                            Ok(Some((ns, sc))) => (Some(ns), sc),
                            Ok(None) => (None, 0),
                            Err(e) => {
                                tracing::warn!(target: "kafka", topic = %name, error = %e, "cannot place topic bucket");
                                topics.push(topic(&name, LEADER_NOT_AVAILABLE, 0, 0));
                                continue;
                            }
                        }
                    } else {
                        (None, 0)
                    };
                    // The width row first: a node that lists the queue has
                    // applied it, and the console knows a Kafka topic by it.
                    // Only where no row is: a topic created a moment ago
                    // through another node keeps the width it was given.
                    let width = ctx.topics.default_partitions();
                    let ns_ref = target_ns.as_deref().unwrap_or("");
                    if let Err(e) = ctx
                        .topics
                        .declare_if_absent(bearer, &name, width, ns_ref)
                        .await
                    {
                        tracing::debug!(target: "kafka", topic = %name, error = %e, "cannot write the topic's width row");
                    }
                    match ctx
                        .queen
                        // Created on first use: no configs, so no retention
                        // (`retention.ms=-1`, as on Kafka's create path here).
                        .create_queue(
                            bearer,
                            &name,
                            ctx.cfg.dedup_window_seconds,
                            None,
                            target_ns.as_deref(),
                        )
                        .await
                    {
                        Ok(()) => {
                            created = true;
                            tracing::info!(target: "kafka", topic = %name, namespace = %ns_ref, sub_cluster = target_sc, "topic created on first use");
                            let width = ctx.topics.default_partitions();
                            if fits(width) {
                                topics.push(topic(&name, NONE, width, target_sc));
                            } else {
                                topics.push(topic(&name, LEADER_NOT_AVAILABLE, 0, target_sc));
                            }
                        }
                        Err(e) => {
                            tracing::warn!(target: "kafka", topic = %name, error = %e, "cannot create the topic");
                            topics.push(topic(&name, LEADER_NOT_AVAILABLE, 0, target_sc));
                        }
                    }
                } else {
                    topics.push(topic(&name, UNKNOWN_TOPIC_OR_PARTITION, 0, 0));
                }
            }
            if created {
                ctx.topics.invalidate();
            }
        }
    }
    Some(resp.with_topics(topics))
}

pub fn find_coordinator(
    ctx: &Arc<Ctx>,
    _req: FindCoordinatorRequest,
    _version: i16,
) -> FindCoordinatorResponse {
    let view = ctx.broker.cluster();
    match view.leader_node() {
        Some(n) => FindCoordinatorResponse::default()
            .with_error_code(NONE)
            .with_node_id(BrokerId(n.id))
            .with_host(s(n.host.clone()))
            .with_port(n.port),
        None => FindCoordinatorResponse::default()
            .with_error_code(COORDINATOR_NOT_AVAILABLE)
            .with_node_id(BrokerId(-1))
            .with_host(s(""))
            .with_port(-1),
    }
}

/// InitProducerId. An idempotent producer's id is unique without a round
/// trip: the clock, the node, and a counter. A transactional producer's id is
/// its `transactional.id`'s, kept across restarts at the next epoch
/// ([`crate::txn::Txns::init`]), which only the coordinator (the raft leader)
/// hands out.
pub async fn init_producer_id(
    ctx: &Arc<Ctx>,
    conn: &Conn,
    req: InitProducerIdRequest,
) -> InitProducerIdResponse {
    let fail = |code: i16| {
        InitProducerIdResponse::default()
            .with_error_code(code)
            .with_producer_id(ProducerId(-1))
            .with_producer_epoch(-1)
    };
    if let Some(tid) = req.transactional_id.as_ref().filter(|t| !t.0.is_empty()) {
        if !ctx.broker.cluster().leads() {
            return fail(NOT_COORDINATOR);
        }
        return match ctx
            .txns
            .init(
                conn.bearer.as_deref(),
                tid.0.as_str(),
                req.transaction_timeout_ms,
                (req.producer_id.0, req.producer_epoch),
            )
            .await
        {
            Ok((pid, epoch)) => InitProducerIdResponse::default()
                .with_producer_id(ProducerId(pid))
                .with_producer_epoch(epoch),
            Err(code) => fail(code),
        };
    }
    if req.producer_id.0 >= 0 && req.producer_epoch >= 0 && req.producer_epoch < i16::MAX - 1 {
        // KIP-360: the producer bumps its own epoch and keeps its id.
        return InitProducerIdResponse::default()
            .with_producer_id(req.producer_id)
            .with_producer_epoch(req.producer_epoch + 1);
    }
    let seq = ctx.producer_ids.fetch_add(1, Ordering::Relaxed);
    let view = ctx.broker.cluster();
    let raw_node = (view.node_id.max(0) & 0xffff) as i64;
    let node = if view.local_sub_cluster == 0 {
        raw_node
    } else {
        (view.local_sub_cluster as i64) * 4 + raw_node
    };
    let id = ((now_ms() & ((1 << 41) - 1)) << 20) | ((node & 0xf) << 16) | (seq as i64 & 0xffff);
    InitProducerIdResponse::default()
        .with_producer_id(ProducerId(id))
        .with_producer_epoch(0)
}
