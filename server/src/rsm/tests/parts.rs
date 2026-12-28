//! A sub-cluster as a router reaches it, which answers its API as a test says.

use crate::rsm::facade::{
    AckOut, AckReq, ApiOut, ApiReq, DepthOut, DepthReq, DlqHeadOut, DlqHeadReq, KvFailure, KvOut,
    KvReq, PendingReq, PopDiscoverReq, PopOut, PopPinnedReq, PopReq, PushOut, PushReq, RaftHealth,
    RenewOut, RenewReq, ReqCtx, Rsm, RsmError, TxnOut, TxnReq,
};

/// What a [`Part`] says to a call: `None`, never anything.
type Says<Q, A> = Box<dyn Fn(&ReqCtx, &Q) -> Option<A> + Send + Sync>;

pub(crate) struct Part {
    api: Says<ApiReq, Result<ApiOut, RsmError>>,
    kv: Says<KvReq, Result<KvOut, KvFailure>>,
}

impl Part {
    /// Its KV has no rows.
    pub(crate) fn new(
        api: impl Fn(&ReqCtx, &ApiReq) -> Option<Result<ApiOut, RsmError>> + Send + Sync + 'static,
    ) -> Part {
        Part {
            api: Box::new(api),
            kv: Box::new(|_, _| {
                Some(Ok(KvOut {
                    results: vec![serde_json::json!({"rows": []})],
                }))
            }),
        }
    }

    /// Every call is answered `status` with `body`.
    pub(crate) fn answers(status: u16, body: serde_json::Value) -> Part {
        Part::new(move |_, _| Some(Ok(ApiOut::json(status, body.to_string()))))
    }

    /// It has no leader.
    pub(crate) fn down() -> Part {
        Part::new(|_, _| Some(Err(RsmError::NoLeader)))
    }

    /// It takes a call and never answers.
    pub(crate) fn hangs() -> Part {
        Part::new(|_, _| None)
    }

    pub(crate) fn with_kv(
        mut self,
        kv: impl Fn(&ReqCtx, &KvReq) -> Option<Result<KvOut, KvFailure>> + Send + Sync + 'static,
    ) -> Part {
        self.kv = Box::new(kv);
        self
    }
}

#[async_trait::async_trait]
impl Rsm for Part {
    async fn api(&self, ctx: ReqCtx, req: ApiReq) -> Result<ApiOut, RsmError> {
        match (self.api)(&ctx, &req) {
            Some(said) => said,
            None => std::future::pending().await,
        }
    }
    async fn kv(&self, ctx: ReqCtx, req: KvReq) -> Result<KvOut, KvFailure> {
        match (self.kv)(&ctx, &req) {
            Some(said) => said,
            None => std::future::pending().await,
        }
    }
    fn health(&self) -> RaftHealth {
        crate::rsm::facade::NotReady::default().health()
    }
    async fn push(&self, _: ReqCtx, _: PushReq) -> Result<PushOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn pop_wildcard(&self, _: ReqCtx, _: PopReq) -> Result<PopOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn pop_pinned(&self, _: ReqCtx, _: PopPinnedReq) -> Result<PopOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn pop_discover(&self, _: ReqCtx, _: PopDiscoverReq) -> Result<PopOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn ack(&self, _: ReqCtx, _: AckReq) -> Result<AckOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn renew(&self, _: ReqCtx, _: RenewReq) -> Result<RenewOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn transaction(&self, _: ReqCtx, _: TxnReq) -> Result<TxnOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn dlq_head(&self, _: ReqCtx, _: DlqHeadReq) -> Result<DlqHeadOut, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn has_pending(&self, _: ReqCtx, _: PendingReq) -> Result<bool, RsmError> {
        Err(RsmError::Unsupported)
    }
    async fn depth(&self, _: ReqCtx, _: DepthReq) -> Result<DepthOut, RsmError> {
        Err(RsmError::Unsupported)
    }
}
