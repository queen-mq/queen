//! An ephemeral queue whose namespace moved to another sub-cluster. A node
//! routes a request by its catalog copy, read again every 10 s, so for up to
//! 10 s after a move it can send the request to the sub-cluster the namespace
//! left, or serve it there itself. The rings are node memory outside the log:
//! what the old home takes after the move is read by nobody (Jepsen
//! mv-eph-step, 2026-12-21: both sub-clusters served the moved namespace for
//! up to 10 s after each move; 16 acknowledged pushes lost, 11 of them sent
//! after the move had ended).
//!
//! What it pins, with each node's facade scripted (what its sub-cluster's own
//! owner rows say of the namespace, and what its catalog copy says):
//!
//! - a request relayed to the sub-cluster the namespace left is refused, with
//!   where the namespace lives, and nothing is taken or delivered there;
//! - a push while the namespace is frozen there (a move is giving it away)
//!   is refused, to be sent again; a pop still drains the rings;
//! - a client's request to a node of the old home goes to the new home;
//! - a relay the old home refused goes where the namespace lives now.
//!
//! The module is a child of `handlers/ephemeral.rs` (`#[path]`, resolved from
//! `src/handlers/`), so `use super::*` reaches its private items.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::extract::{Extension, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri};

use super::*;
use crate::auth::AuthedSub;
use crate::config::DEFAULT_TENANT;
use crate::handlers::AppState;
use crate::namespaces::WrongGroup;
use crate::peerclient::{SC_FWD_HEADER, TOKEN_HEADER};
use crate::rsm::facade::{
    AckOut, AckReq, DepthOut, DepthReq, DlqHeadOut, DlqHeadReq, NotReady, PendingReq,
    PopDiscoverReq, PopOut, PopPinnedReq, PopReq, PushOut, PushReq, RaftHealth, RenewOut, RenewReq,
    ReqCtx, Rsm, RsmError, TxnOut, TxnReq,
};
use crate::tenant::Tenant;

const QUEUE: &str = "inbox";

/// A node's facade: what its sub-cluster's own rows say of the queue's
/// namespace (`home`), and the sub-cluster its catalog copy names (`copy`:
/// the HTTP addresses of another one, `None` for its own), which a learned
/// placement replaces by `after`. Everything else is the stub's.
struct Scripted {
    stub: NotReady,
    home: EphHome,
    copy: Mutex<Option<Vec<String>>>,
    after: Option<Vec<String>>,
    /// Where the tenant's catalog says the queue is declared, when that is
    /// not this node's sub-cluster.
    declared: Option<WrongGroup>,
    taught: Mutex<Vec<WrongGroup>>,
}

impl Scripted {
    fn new(home: EphHome, copy: Option<Vec<String>>, after: Option<Vec<String>>) -> Arc<Self> {
        Arc::new(Self::plain(home, copy, after))
    }

    fn plain(home: EphHome, copy: Option<Vec<String>>, after: Option<Vec<String>>) -> Self {
        Scripted {
            stub: NotReady::new(),
            home,
            copy: Mutex::new(copy),
            after,
            declared: None,
            taught: Mutex::new(Vec::new()),
        }
    }

    /// A node of the tenant's home, whose own rows know nothing of the queue:
    /// the catalog has it declared at `at`.
    fn home_of_another(at: WrongGroup) -> Arc<Self> {
        Arc::new(Scripted {
            declared: Some(at),
            ..Self::plain(EphHome::Here, None, None)
        })
    }

    fn taught(&self) -> Vec<WrongGroup> {
        self.taught.lock().unwrap().clone()
    }
}

#[async_trait]
impl Rsm for Scripted {
    async fn push(&self, ctx: ReqCtx, req: PushReq) -> Result<PushOut, RsmError> {
        self.stub.push(ctx, req).await
    }
    async fn pop_wildcard(&self, ctx: ReqCtx, req: PopReq) -> Result<PopOut, RsmError> {
        self.stub.pop_wildcard(ctx, req).await
    }
    async fn pop_pinned(&self, ctx: ReqCtx, req: PopPinnedReq) -> Result<PopOut, RsmError> {
        self.stub.pop_pinned(ctx, req).await
    }
    async fn pop_discover(&self, ctx: ReqCtx, req: PopDiscoverReq) -> Result<PopOut, RsmError> {
        self.stub.pop_discover(ctx, req).await
    }
    async fn ack(&self, ctx: ReqCtx, req: AckReq) -> Result<AckOut, RsmError> {
        self.stub.ack(ctx, req).await
    }
    async fn renew(&self, ctx: ReqCtx, req: RenewReq) -> Result<RenewOut, RsmError> {
        self.stub.renew(ctx, req).await
    }
    async fn transaction(&self, ctx: ReqCtx, req: TxnReq) -> Result<TxnOut, RsmError> {
        self.stub.transaction(ctx, req).await
    }
    async fn dlq_head(&self, ctx: ReqCtx, req: DlqHeadReq) -> Result<DlqHeadOut, RsmError> {
        self.stub.dlq_head(ctx, req).await
    }
    async fn has_pending(&self, ctx: ReqCtx, req: PendingReq) -> Result<bool, RsmError> {
        self.stub.has_pending(ctx, req).await
    }
    async fn depth(&self, ctx: ReqCtx, req: DepthReq) -> Result<DepthOut, RsmError> {
        self.stub.depth(ctx, req).await
    }
    fn health(&self) -> RaftHealth {
        self.stub.health()
    }
    async fn ephemeral_sub_cluster_addrs(
        &self,
        _tenant: &str,
        _queue: &str,
        _namespace: Option<&str>,
    ) -> Option<Vec<String>> {
        self.copy.lock().unwrap().clone()
    }
    fn ephemeral_home(&self, _tenant: &str, _queue: &str, _namespace: Option<&str>) -> EphHome {
        self.home.clone()
    }
    async fn ephemeral_declared_elsewhere(
        &self,
        _tenant: &str,
        _queue: &str,
    ) -> Option<WrongGroup> {
        self.declared.clone()
    }
    fn learn_placement(&self, _tenant: &str, at: &WrongGroup) {
        self.taught.lock().unwrap().push(at.clone());
        *self.copy.lock().unwrap() = self.after.clone();
    }
}

/// One broker's state over `rsm`: its rings are node RAM.
fn node(rsm: Arc<Scripted>) -> Arc<AppState> {
    let mut cfg = crate::config::load();
    cfg.ephemeral_require_grant = false;
    cfg.tenancy_header = false;
    crate::handlers::raft::build_raft_state_with(&cfg, Some(rsm)).expect("state")
}

/// Serve `st`'s router, auth off, on a port of its own; its base URL.
async fn serve(st: &Arc<AppState>) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = l.local_addr().expect("addr");
    let mut auth = crate::config::load().auth;
    auth.enabled = false;
    let router = crate::handlers::raft::build_raft_router(
        st.clone(),
        crate::auth::Authenticator::new(auth),
        false,
    );
    tokio::spawn(async move {
        let _ = axum::serve(l, router).await;
    });
    format!("http://{addr}")
}

/// The headers of a request another sub-cluster relayed here.
fn relayed() -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(SC_FWD_HEADER, HeaderValue::from_static("1"));
    h.insert(
        TOKEN_HEADER,
        HeaderValue::from_str(crate::peerclient::test_token()).expect("token"),
    );
    h
}

async fn answer(resp: Response) -> (StatusCode, serde_json::Value) {
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("body");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
    )
}

async fn push(st: &Arc<AppState>, headers: HeaderMap) -> (StatusCode, serde_json::Value) {
    let body = Bytes::from(format!(
        "{{\"queue\":\"{QUEUE}\",\"partition\":\"p0\",\"messages\":[{{\"payload\":{{\"n\":1}}}}]}}"
    ));
    answer(
        handle_ephemeral_push(
            State(st.clone()),
            Extension(AuthedSub(None)),
            Extension(Tenant::default_tenant()),
            headers,
            body,
        )
        .await,
    )
    .await
}

async fn pop(st: &Arc<AppState>, headers: HeaderMap) -> (StatusCode, serde_json::Value) {
    let uri: Uri =
        format!("/api/v1/ephemeral/pop?queue={QUEUE}&partition=p0&commitOnDelivery=true")
            .parse()
            .expect("uri");
    let q: Query<HashMap<String, String>> = Query::try_from_uri(&uri).expect("query");
    answer(
        handle_ephemeral_pop(
            State(st.clone()),
            Extension(AuthedSub(None)),
            Extension(Tenant::default_tenant()),
            headers,
            uri,
            q,
        )
        .await,
    )
    .await
}

/// What `st`'s rings hold of the queue.
fn held(st: &AppState) -> i64 {
    st.ephemeral.depth(DEFAULT_TENANT, QUEUE).map_or(0, |d| d.0)
}

/// One message in `st`'s rings, as a push before the move left it.
fn left_behind(st: &AppState) {
    st.ephemeral
        .push(
            DEFAULT_TENANT,
            QUEUE,
            "p0",
            vec![b"{\"n\":0}".to_vec().into_boxed_slice()],
            crate::util::now_epoch_ms(),
        )
        .expect("push");
}

fn ledger_in(group: usize, version: u64) -> WrongGroup {
    WrongGroup {
        group,
        namespace: Some("ledger".into()),
        queue: None,
        placed: true,
        version: Some(version),
    }
}

/// A request relayed from another sub-cluster to the one the namespace left
/// is refused, with where the namespace lives in words the relaying broker
/// reads back, and is never relayed again: nothing is taken into the rings
/// here, and nothing is delivered from them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_relayed_request_for_a_namespace_that_left_is_refused_and_nothing_is_taken() {
    crate::peerclient::test_token();
    let at = ledger_in(1, 2);
    let left = node(Scripted::new(
        EphHome::Elsewhere {
            at: at.clone(),
            addrs: vec!["http://127.0.0.1:9".into()],
        },
        None,
        None,
    ));
    left_behind(&left);

    let (status, body) = push(&left, relayed()).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], crate::namespaces::WRONG_GROUP, "{body}");
    assert_eq!(
        WrongGroup::parse(body["error"].as_str().unwrap_or_default()),
        Some(at.clone()),
        "{body}"
    );
    assert_eq!(held(&left), 1, "the push was not taken");

    let (status, body) = pop(&left, relayed()).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], crate::namespaces::WRONG_GROUP, "{body}");
    assert_eq!(held(&left), 1, "nothing was delivered from here");
}

/// While the namespace is frozen here (a move is about to give it away), a
/// push is refused, to be sent again, and nothing is taken: the move does not
/// carry the rings. A pop is still served: the rings drain.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_push_is_refused_while_its_namespace_is_frozen_and_a_pop_drains() {
    crate::peerclient::test_token();
    let frozen = node(Scripted::new(EphHome::Pausing, None, None));
    left_behind(&frozen);
    for headers in [HeaderMap::new(), relayed()] {
        let (status, body) = push(&frozen, headers).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["code"], "unavailable", "{body}");
        assert_eq!(held(&frozen), 1, "the push was not taken");
    }
    let (status, body) = pop(&frozen, HeaderMap::new()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["messages"].as_array().map(Vec::len), Some(1), "{body}");
    assert_eq!(held(&frozen), 0);
}

/// A client's push to a node of the sub-cluster the namespace left, whose
/// catalog copy still names its own sub-cluster: its sub-cluster's own rows
/// send the push to the new home, and teach the copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_push_to_a_node_its_namespace_left_goes_to_the_new_home() {
    crate::peerclient::test_token();
    let new_home = node(Scripted::new(EphHome::Here, None, None));
    let url = serve(&new_home).await;
    let at = ledger_in(1, 2);
    let left_rsm = Scripted::new(
        EphHome::Elsewhere {
            at: at.clone(),
            addrs: vec![url],
        },
        None,
        None,
    );
    let left = node(left_rsm.clone());

    let (status, body) = push(&left, HeaderMap::new()).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(held(&new_home), 1, "the new home took it");
    assert_eq!(held(&left), 0, "the old home took nothing");
    assert_eq!(left_rsm.taught(), vec![at]);
}

/// A client's node whose catalog copy still names the sub-cluster the
/// namespace left relays there, is refused, learns where the namespace lives
/// now (its own sub-cluster here) and serves the push itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_relay_the_old_home_refuses_goes_where_the_namespace_lives_now() {
    crate::peerclient::test_token();
    let at = ledger_in(0, 3);
    let left = node(Scripted::new(
        EphHome::Elsewhere {
            at: at.clone(),
            addrs: vec!["http://127.0.0.1:9".into()],
        },
        None,
        None,
    ));
    let left_url = serve(&left).await;
    let asker_rsm = Scripted::new(EphHome::Here, Some(vec![left_url]), None);
    let asker = node(asker_rsm.clone());

    let (status, body) = push(&asker, HeaderMap::new()).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(held(&asker), 1, "served where the namespace lives now");
    assert_eq!(held(&left), 0, "the old home took nothing");
    assert_eq!(asker_rsm.taught(), vec![at]);
}

/// A queue declared in another sub-cluster a moment ago, in words the catalog
/// has and the home's own rows do not.
fn inbox_in(group: usize) -> WrongGroup {
    WrongGroup {
        queue: Some(QUEUE.into()),
        ..ledger_in(group, 2)
    }
}

/// A node whose catalog copy is older than the queue's declaration sends the
/// push to the tenant's home. The home takes nothing and says where the queue
/// is declared: the push goes there, and that is where a consumer finds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_push_for_a_queue_just_declared_elsewhere_is_not_taken_by_the_home() {
    crate::peerclient::test_token();
    let owner = node(Scripted::new(EphHome::Here, None, None));
    let owner_url = serve(&owner).await;
    let home = node(Scripted::home_of_another(inbox_in(1)));
    let home_url = serve(&home).await;
    let behind = Scripted::new(EphHome::Here, Some(vec![home_url]), Some(vec![owner_url]));
    let at_client = node(behind.clone());

    let (status, body) = push(&at_client, HeaderMap::new()).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(held(&home), 0, "acknowledged, and read by nobody");
    assert_eq!(held(&at_client), 0);
    assert_eq!(behind.taught(), vec![inbox_in(1)]);
    let (status, body) = pop(&owner, HeaderMap::new()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["messages"].as_array().map(Vec::len), Some(1), "{body}");
}

/// The node that is behind is one of the sub-cluster the queue is declared
/// in: refused by the home, it serves the push itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_behind_its_own_sub_clusters_declaration_serves_the_push_itself() {
    crate::peerclient::test_token();
    let home = node(Scripted::home_of_another(inbox_in(1)));
    let home_url = serve(&home).await;
    let owner = node(Scripted::new(EphHome::Here, Some(vec![home_url]), None));

    let (status, body) = push(&owner, HeaderMap::new()).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(held(&home), 0, "acknowledged, and read by nobody");
    assert_eq!(held(&owner), 1);
}
