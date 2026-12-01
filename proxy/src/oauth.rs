//! Human identity endpoints. OWNER: Agent G (Track A).
//!
//!   * local login (bcrypt) + session JWT in an httpOnly cookie
//!   * Google OAuth (authorization-code + OIDC id_token, port of
//!     proxy/src/google-auth.js): token exchange, id_token verify against
//!     Google's JWKS, verified-email-only linking, opt-in auto-provision
//!   * GitHub OAuth (OAuth2 *without* OIDC): /user + /user/emails, verified
//!     primary email only, same resolve/link/provision path
//!   * `/auth/me`, `/auth/session-token` (short Bearer for the SPA, and the
//!     fleet dashboard handoff, see `session_token`), logout
//!
//! Sessions are proxy-minted user JWTs (`auth::Keys::mint_user_jwt`). A session
//! token is NOT cluster-scoped (`cluster=None`): its `role` claim is a
//! placeholder — the real per-cluster role is resolved live from `cluster_roles`
//! by `auth::authenticate`, so a session grants nothing without a membership row.
//!
//! Injectability for tests: the security-critical logic is factored into pure
//! functions (`sign_state`/`verify_state`, `is_safe`, `decide_resolution`,
//! `validate_google_claims`, `select_github_email`) exercised directly with
//! synthetic token-exchange / userinfo payloads — no network or DB in unit tests.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::extract::{Form, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use base64::engine::general_purpose::STANDARD as B64;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64_URL;
use base64::Engine;
use jsonwebtoken::{decode, decode_header, Algorithm, DecodingKey, Validation};
use rand::rngs::OsRng;
use rand::RngCore;
use ring::hmac;
use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::errors;
use crate::httpget;
use crate::state::{Role, St};
use crate::store::web::{self, UserRef};

// ---------------------------------------------------------------------------
// constants
// ---------------------------------------------------------------------------

const GOOGLE_AUTHORIZE_URL: &str = "https://accounts.google.com/o/oauth2/v2/auth";
const GOOGLE_TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
const GOOGLE_JWKS_URL: &str = "https://www.googleapis.com/oauth2/v3/certs";
const GOOGLE_ISSUERS: [&str; 2] = ["https://accounts.google.com", "accounts.google.com"];

const GITHUB_AUTHORIZE_URL: &str = "https://github.com/login/oauth/authorize";
const GITHUB_TOKEN_URL: &str = "https://github.com/login/oauth/access_token";
const GITHUB_USER_URL: &str = "https://api.github.com/user";
const GITHUB_EMAILS_URL: &str = "https://api.github.com/user/emails";

/// Placeholder role for a non-cluster-scoped session token (see module docs).
const SESSION_ROLE: &str = "viewer";
/// Signed OAuth `state` lifetime (nonce + next round-trip through the provider).
const STATE_TTL_S: i64 = 300;
/// Short Bearer handed to the SPA by `/auth/session-token`.
const SESSION_TOKEN_TTL_S: u64 = 900;
/// Per-IP login throttle: at most LOGIN_MAX attempts per LOGIN_WINDOW.
const LOGIN_WINDOW: Duration = Duration::from_secs(60);
const LOGIN_MAX: u32 = 10;
/// Google JWKS cache lifetime.
const JWKS_TTL: Duration = Duration::from_secs(3600);
/// Timeout for every outbound provider call (token exchange, userinfo, JWKS).
const HTTP_TIMEOUT: Duration = Duration::from_secs(10);

pub fn router() -> Router<St> {
    Router::new()
        .route("/login", get(login_page).post(login_post))
        .route("/logout", post(logout))
        .route("/me", get(me))
        .route("/session-token", get(session_token))
        .route("/google", get(google_start))
        .route("/google/callback", get(google_callback))
        .route("/github", get(github_start))
        .route("/github/callback", get(github_callback))
}

// ---------------------------------------------------------------------------
// request shapes
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct StartQuery {
    next: Option<String>,
}

/// `/auth/session-token`. Both absent on the SPA's own call; both present on a
/// dashboard handoff. Unknown parameters are ignored rather than rejected: the
/// minter is a different codebase, and a 400 here would be a broken console.
#[derive(Deserialize)]
struct SessionTokenQuery {
    token: Option<String>,
    next: Option<String>,
}

#[derive(Deserialize)]
struct CallbackQuery {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
}

#[derive(Deserialize)]
struct LoginForm {
    email: String,
    password: String,
    next: Option<String>,
}

// ---------------------------------------------------------------------------
// local login
// ---------------------------------------------------------------------------

async fn login_page(State(st): State<St>, Query(q): Query<StartQuery>) -> Response {
    let next = safe_next(q.next.as_deref());
    html(StatusCode::OK, render_login(&st, &next, None))
}

async fn login_post(
    State(st): State<St>,
    headers: HeaderMap,
    peer: Option<axum::Extension<crate::harden::ClientIp>>,
    Form(form): Form<LoginForm>,
) -> Response {
    let next = safe_next(form.next.as_deref());
    // Behind the W7 edge the client IP is the resolved peer (XFF only from
    // trusted proxies) and the guard backs off per IP AND per account; without
    // the edge (a router built without it, as in tests) the per-IP throttle
    // on the headers applies.
    let Some(axum::Extension(crate::harden::ClientIp(ip))) = peer else {
        let ip = client_ip(&headers);
        if let Err(retry) = throttle(&ip) {
            return errors::err_429(errors::CODE_RATE_LIMITED, retry, "too many login attempts");
        }
        return match verify_local(&st, &form.email, &form.password).await {
            Some(user) => establish_session(&st, &headers, user, &next).await,
            None => html(
                StatusCode::UNAUTHORIZED,
                render_login(&st, &next, Some("Invalid email or password.")),
            ),
        };
    };
    let guard = crate::harden::LoginGuard::global();
    let account = form.email.trim().to_ascii_lowercase();
    if let Err(retry) = guard.check(ip, &account) {
        return errors::err_429(
            errors::CODE_RATE_LIMITED,
            retry.secs(),
            "too many login attempts",
        );
    }
    match verify_local(&st, &form.email, &form.password).await {
        Some(user) => {
            guard.record_success(ip, &account);
            establish_session(&st, &headers, user, &next).await
        }
        None => {
            guard.record_failure(ip, &account);
            html(
                StatusCode::UNAUTHORIZED,
                render_login(&st, &next, Some("Invalid email or password.")),
            )
        }
    }
}

/// bcrypt-verify a local password. None on: no store, unknown email,
/// OAuth-only user (NULL password_hash), or wrong password. Never
/// distinguishes them to the client (the caller returns a single generic
/// message).
async fn verify_local(st: &St, email: &str, password: &str) -> Option<UserRef> {
    if !st.store.is_some() {
        return None;
    }
    let (user, hash) = web::user_login_by_email(&st.store, email).await.ok()??;
    let hash = hash?;
    if bcrypt::verify(password, &hash).unwrap_or(false) {
        Some(user)
    } else {
        None
    }
}

// ---------------------------------------------------------------------------
// sessions
// ---------------------------------------------------------------------------

/// Mint a session JWT, record the successful login, and redirect to `next`
/// with the session cookie set.
async fn establish_session(st: &St, headers: &HeaderMap, user: UserRef, next: &str) -> Response {
    let token = match st
        .keys
        .mint_user_jwt(user.user_id, SESSION_ROLE, None, st.cfg.jwt_ttl_s)
    {
        Ok(t) => t,
        Err(e) => {
            tracing::error!(target: "oauth", err = %e, "session mint failed");
            // "No signer at all" is a deliberate, bootable configuration, so it
            // gets the configuration answer rather than an opaque 500.
            if !st.keys.can_mint() {
                return err_no_signer();
            }
            return err_500("session token could not be minted");
        }
    };
    record_login(st, user.user_id).await;
    grant_listed_operator(st, user.user_id).await;
    let cookie = session_cookie(st, headers, &token);
    redirect(StatusCode::SEE_OTHER, next, Some(&cookie))
}

/// Persist the account's latest successful authentication and its audit event
/// in one store write. This is best-effort for the same reason the previous
/// login audit was: a temporary store failure must not discard a valid
/// session after password/OAuth verification and token minting succeeded.
async fn record_login(st: &St, user_id: Uuid) {
    if !st.store.is_some() {
        return;
    }
    match web::record_user_login(&st.store, user_id).await {
        Ok(()) => {}
        // The old path returned silently when the pool had no connection.
        Err(e) if e.is_unavailable() => {}
        Err(e) => tracing::warn!(target: "oauth", err = %e, "record_user_login failed (non-fatal)"),
    }
}

/// `QUEEN_PROXY_OPERATORS` at sign-in: an account created after the boot sync
/// (OAuth auto-provision) holds the operator flag from its first session.
/// Best-effort like `record_login`: the next boot's sync grants it anyway.
async fn grant_listed_operator(st: &St, user_id: Uuid) {
    let Some(listed) = st.cfg.operators.as_deref() else {
        return;
    };
    if listed.is_empty() || !st.store.is_some() {
        return;
    }
    match web::grant_listed_operator(&st.store, user_id, listed).await {
        Ok(true) => {
            st.keys.invalidate_operator(user_id);
            tracing::info!(target: "oauth", user = %user_id, "operator granted at sign-in (QUEEN_PROXY_OPERATORS)");
        }
        Ok(false) => {}
        Err(e) => {
            tracing::warn!(target: "oauth", err = %e, "operator grant at sign-in failed (non-fatal)")
        }
    }
}

/// Log out: deny-list the presented session, then clear the cookie.
///
/// Revocation is what actually ends the session. Clearing the cookie only stops
/// *this browser* from sending a token that stays valid for the rest of its TTL
/// (`jwt_ttl_s`, a day by default) — anything that copied it keeps working.
///
/// Scope: only the cookie's own jti is deny-listed. The short bearers handed to
/// the SPA by `/auth/session-token` carry their own jti and are not tracked, so
/// they run out their `SESSION_TOKEN_TTL_S` (15 min).
async fn logout(State(st): State<St>, headers: HeaderMap) -> Response {
    revoke_presented_session(&st, &headers).await;
    let mut resp = json_response(StatusCode::OK, json!({ "ok": true }));
    for cookie in clear_cookies(&st, &headers) {
        if let Ok(v) = HeaderValue::from_str(&cookie) {
            resp.headers_mut().append(header::SET_COOKIE, v);
        }
    }
    resp
}

/// Best-effort `revoke_session(jti, exp, 'user', sub)` for whatever
/// session the request presents. Every miss is silent by design — no cookie, a
/// malformed or already-expired one, no store: there is nothing left to revoke
/// and the logout still has to succeed (a logout that 500s leaves the user
/// looking logged in). A failed store call is warned, not surfaced: the cookie
/// is cleared either way. On the single binary the deny-list row is
/// `px.revoked #<jti>`, living exactly as long as the token (store::web).
async fn revoke_presented_session(st: &St, headers: &HeaderMap) {
    let Some(tok) = presented_session(st, headers) else {
        return;
    };
    let Ok(claims) = st.keys.verify_jwt_claims(&tok) else {
        return;
    };
    if !st.store.is_some() {
        return;
    }
    // exp is the token's own, so the row can go once it expires.
    match web::revoke_session(&st.store, &claims.jti, claims.exp, claims.user_id).await {
        Ok(()) => {
            st.keys.note_revoked(&claims.jti);
            tracing::info!(target: "oauth", user_id = %claims.user_id, "session revoked on logout");
        }
        Err(e) if e.is_unavailable() => {
            tracing::warn!(target: "oauth", "store unavailable; session cookie cleared but token stays valid until exp");
        }
        Err(e) => {
            tracing::warn!(target: "oauth", err = %e, "revoke_session failed; cookie cleared but token stays valid until exp");
        }
    }
}

/// Everything the SPA needs to render itself, in one call: who you are,
/// whether you are an operator (and whether that means anything on this cell),
/// which cluster you are acting on, and the list you may switch to. The single
/// source of truth for the nav and the tenant selector — the SPA must never
/// infer a permission.
///
/// Deliberately NOT under `/api/console/*`: those endpoints resolve a cluster
/// from Host and 421 when it names none, which is exactly the situation one
/// webapp hostname puts every request in. This one needs no cluster at all.
async fn me(State(st): State<St>, headers: HeaderMap) -> Response {
    // An API-KEY bearer is answered by `kafka_identity` (see that module for
    // why this route and not a new one). `None` for everything else — no api
    // key, a session bearer, a cookie — so the browser path below is unchanged.
    if let Some(resp) = crate::kafka_identity::bearer_me(&st, &headers).await {
        return resp;
    }
    // Cookie only: `/auth/me` describes the BROWSER's session. A bearer would
    // answer the same, but the SPA boots from the cookie and keeping one
    // source here avoids reporting a session the browser does not hold.
    let Some(tok) = presented_session(&st, &headers) else {
        return errors::err_401("no session");
    };
    let claims = match st.keys.verify_jwt_claims(&tok) {
        Ok(c) => c,
        Err(_) => return errors::err_401("invalid session"),
    };
    // A signature-valid session is not necessarily a live one: logout
    // deny-lists the jti, so the deny-list has to be consulted here too
    // or a copied cookie keeps reporting a healthy session after its
    // owner signed out.
    if st.keys.is_revoked(&st.store, &claims.jti).await {
        return errors::err_401("invalid session");
    }

    let is_operator = st.keys.is_operator(&st.store, claims.user_id).await;
    let operator_live = st.cfg.operator_enabled && is_operator;

    let mut email: Option<String> = None;
    let mut tenant_slug: Option<String> = None;
    let mut clusters: Vec<Value> = Vec::new();
    if st.store.is_some() {
        // The store is reached twice (row, then list); an outage is the same
        // pair of warnings and the same empty answer the one-connection
        // version gave.
        match web::me_user(&st.store, claims.user_id).await {
            Ok(Some(row)) => {
                email = Some(row.email);
                tenant_slug = Some(row.tenant_slug);
            }
            Ok(None) => {
                // The session outlived its user row (deleted, or a dev
                // store reset). Nothing to render — send the SPA to
                // login rather than an identity with no owner.
                return errors::err_401("session no longer valid");
            }
            Err(e) if e.is_unavailable() => {
                tracing::warn!(target: "oauth", err = %e, "me: store unavailable")
            }
            Err(e) => tracing::warn!(target: "oauth", err = %e, "me: user lookup failed"),
        }
        // A live operator selects among ALL clusters, as admin — the
        // effective role acting.rs gives them, membership row or not, so the
        // nav the SPA draws matches what the data plane will actually allow.
        match web::me_clusters(&st.store, claims.user_id, operator_live).await {
            Ok(rows) => {
                clusters = rows
                    .into_iter()
                    .map(|r| {
                        json!({
                            "id": r.id,
                            "slug": r.slug,
                            "role": r.role,
                            "tenant_slug": r.tenant_slug,
                            "tenant_id": r.tenant_id,
                            "status": r.status,
                            // The CELL backing this cluster. A cluster row
                            // names both a tenant and a cell, so one
                            // selector picks the tenant to scope by AND the
                            // broker to forward to — and the UI can label
                            // cell-level numbers as such instead of letting
                            // them read as the tenant's own.
                            "cell_slug": r.cell_slug,
                        })
                    })
                    .collect();
            }
            Err(e) if e.is_unavailable() => {}
            Err(e) => tracing::warn!(target: "oauth", err = %e, "me: cluster list failed"),
        }
    }

    // The cluster this very request would act on, resolved by the same code
    // the data plane uses (act-as header, else Host — and on a shared host, the
    // credential). A failure is reported as `null`, never as an error:
    // /auth/me must still answer so the SPA can draw the selector and let the
    // user pick a cluster that DOES work. On a shared host that is the NORMAL
    // first load: the session has not named a cluster yet, so `null` here is
    // precisely the signal that the selector must be shown.
    let acting = crate::acting::peek_ctx(&st, &headers)
        .await
        .map(|ctx| json!({ "id": ctx.cluster_id.to_string(), "slug": ctx.slug }));

    json_response(
        StatusCode::OK,
        json!({
            "user_id": claims.user_id.to_string(),
            "email": email,
            "tenant_slug": tenant_slug,
            // The stored bit vs. what it grants HERE. Both, because a cell
            // with the flag off must render as a plain tenant dashboard.
            "is_operator": is_operator,
            "operator_enabled": st.cfg.operator_enabled,
            "operator_live": operator_live,
            "acting_cluster": acting,
            "clusters": clusters,
            "act_cluster_header": crate::config::ACT_CLUSTER_HEADER,
            // Kept from the original shape. `role` is the session token's
            // PLACEHOLDER claim, not a permission — the per-cluster roles in
            // `clusters` above are the real ones.
            "role": role_str(claims.role),
            "cluster": claims.cluster.map(|u| u.to_string()),
        }),
    )
}

/// TWO endpoints share this path, told apart by what the host can DO.
///
/// **Mint-capable host**: the SPA's own call. Reads the session cookie and
/// mints the short Bearer it uses for the data plane. Unchanged, query or no
/// query: the auth host keeps exactly the behaviour it has always had.
///
/// **Verify-only host with `?token=`**: the fleet dashboard handoff. The
/// control plane redirects a browser here with a session it minted
/// (`queen-control`'s `cell/console.rs`), and this host, which holds the public
/// key and no signer, VERIFIES that token and adopts it as the cookie.
///
/// Establishing was wired to minting, and on a verify-only host minting is the
/// one thing that cannot work: the handoff answered 503 `not_configured` with
/// the token sitting unread in the URL beside it, because the handler had no
/// query extractor at all. Measured against a real cell on 2026-08-28. The two
/// operations were never the same one: a host with no signer can still verify
/// a signature perfectly well, and that is all an establish needs.
///
/// The cookie's life is the TOKEN's own remaining life, not `jwt_ttl_s`: this
/// host cannot mint a replacement, so the console lives exactly as long as what
/// it was handed and no longer. A cookie outliving its token would just be a
/// session that 401s while looking present.
async fn session_token(
    State(st): State<St>,
    headers: HeaderMap,
    Query(q): Query<SessionTokenQuery>,
) -> Response {
    if is_handoff(st.keys.can_mint(), q.token.as_deref()) {
        // `is_handoff` already established it is Some and non-blank.
        let presented = q.token.as_deref().unwrap_or("").trim();
        return establish_handoff(&st, &headers, presented, q.next.as_deref()).await;
    }
    let Some(tok) = presented_session(&st, &headers) else {
        return errors::err_401("no session");
    };
    let claims = match st.keys.verify_jwt_claims(&tok) {
        Ok(c) => c,
        Err(_) => return errors::err_401("invalid session"),
    };
    // Minting from a revoked session would hand out a NEW jti that the
    // deny-list has never seen — a logout could then be outlived by a bearer
    // derived from the dead cookie. The check has to happen before the mint.
    if st.keys.is_revoked(&st.store, &claims.jti).await {
        return errors::err_401("invalid session");
    }
    match st.keys.mint_user_jwt(
        claims.user_id,
        SESSION_ROLE,
        claims.cluster,
        SESSION_TOKEN_TTL_S,
    ) {
        Ok(token) => json_response(
            StatusCode::OK,
            json!({ "token": token, "expires_in": SESSION_TOKEN_TTL_S }),
        ),
        Err(e) => {
            tracing::error!(target: "oauth", err = %e, "session-token mint failed");
            if !st.keys.can_mint() {
                return err_no_signer();
            }
            err_500("session token could not be minted")
        }
    }
}

/// Is this request the handoff rather than the SPA's mint call?
///
/// A host that CAN mint is never the handoff, whatever the query says. That is
/// what keeps the auth host's `/auth/session-token` byte-for-byte what it was:
/// the new behaviour is unreachable on the only host that had the old one.
fn is_handoff(can_mint: bool, token: Option<&str>) -> bool {
    !can_mint && token.map(|t| !t.trim().is_empty()).unwrap_or(false)
}

/// What a presented handoff token earns. Pure (signature, issuer, audience and
/// expiry, plus the redirect target), so the whole matrix is pinned by tests
/// without a `Config`, a pool or a router. The deny-list, which needs the DB, is
/// the caller's half.
#[derive(Debug, PartialEq, Eq)]
enum Handoff {
    /// Verified. Adopt the presented token as the cookie for `max_age_s` and
    /// send the browser on to `next`.
    Establish {
        next: String,
        max_age_s: u64,
        jti: String,
    },
    /// Refused, carrying the reason for the LOG. Every one of them answers the
    /// client the same 401: which of these it was is not the browser's business,
    /// and the portal that sent it here can read its own audit trail.
    Refuse(&'static str),
}

/// Verify a handoff token against this host's configured public key.
///
/// `now` is injected so the expiry edges are testable. Note what is NOT checked
/// here: `role`. A handoff asserts identity only; the cell resolves the real
/// per-cluster role from its own `cluster_roles`, exactly as it does for a
/// cookie, so a token whose placeholder role says `viewer` grants nothing by
/// saying it.
fn decide_handoff(keys: &crate::auth::Keys, token: &str, next: Option<&str>, now: i64) -> Handoff {
    let claims = match keys.verify_jwt_claims(token) {
        Ok(c) => c,
        Err(e) => {
            // The reason is a fixed string per variant, never the token or any
            // claim inside it.
            return Handoff::Refuse(match e {
                crate::auth::JwtReject::Expired => "expired",
                crate::auth::JwtReject::BadIssuer => "issuer mismatch",
                crate::auth::JwtReject::BadAudience => "minted for another cell",
                crate::auth::JwtReject::BadSignature => "signature invalid",
                crate::auth::JwtReject::NotConfigured => "no verification key configured",
                _ => "malformed token",
            });
        }
    };
    // Verification passes a token that died within jsonwebtoken's 60s clock
    // leeway. That leeway is there so authentication survives skew; it is not a
    // licence to hand out a session with nothing left in it, and a cookie whose
    // Max-Age is zero is a browser instruction to forget it immediately.
    let left = claims.exp - now;
    if left <= 0 {
        return Handoff::Refuse("expired");
    }
    Handoff::Establish {
        next: safe_next(next),
        max_age_s: left as u64,
        jti: claims.jti,
    }
}

/// The verify-only half of `/auth/session-token`: adopt a control-plane session
/// as this host's cookie, then get the token out of the URL.
///
/// The `303` is load-bearing twice over. It re-issues the navigation as a GET of
/// `next` alone, so the address bar, the history entry and every `Referer` the
/// next page emits carry no token: the query is stripped by going somewhere
/// else, not by asking the browser nicely. And it is a redirect the browser
/// performs itself, which is the only way the cookie this response sets is the
/// cookie the next request presents.
async fn establish_handoff(
    st: &St,
    headers: &HeaderMap,
    token: &str,
    next: Option<&str>,
) -> Response {
    let (next, max_age_s, jti) = match decide_handoff(&st.keys, token, next, now_secs()) {
        Handoff::Establish {
            next,
            max_age_s,
            jti,
        } => (next, max_age_s, jti),
        Handoff::Refuse(reason) => {
            tracing::info!(target: "oauth", reason, "console handoff refused");
            return handoff_refused();
        }
    };
    // The handoff token's jti is the control-plane session's own, so one
    // deny-list row kills the fleet cookie and every console it opened. A
    // logged-out session must not be able to open a new one here.
    if st.keys.is_revoked(&st.store, &jti).await {
        tracing::info!(target: "oauth", reason = "revoked", "console handoff refused");
        return handoff_refused();
    }
    tracing::info!(target: "oauth", jti = %jti, ttl_s = max_age_s, "console handoff accepted");
    // The adopted token goes in a CELL-SCOPED cookie, never the fleet one.
    //
    // It names this cell in `aud` and every sibling enforces its own, so
    // writing it to the fleet cookie — which is what this used to do — REPLACED
    // the browser's `.queenmq.cloud` session with a credential only this host
    // accepts, and every sibling console answered 401 BadAudience until the
    // next portal login. Harmless on a one-cell fleet, wrong with two.
    // `auth::cell_cookie_name_of` carries the rest of the argument.
    let secure = cookie_is_secure(st, headers);
    let cookie = handoff_cookie(&st.cfg.cookie_name, token, secure, max_age_s);
    no_store(redirect(StatusCode::SEE_OTHER, &next, Some(&cookie)))
}

/// The `Set-Cookie` an accepted handoff emits. Pure, so the shape the handler
/// ships is the shape the tests pin — the attributes ARE the fix, and a test
/// that rebuilt them beside the handler would keep passing while the handler
/// drifted back to the fleet cookie.
fn handoff_cookie(fleet_name: &str, token: &str, secure: bool, max_age_s: u64) -> String {
    build_session_cookie(
        &crate::auth::cell_cookie_name_of(fleet_name, secure),
        token,
        // No `Domain`: host-only is what keeps the siblings' cookie intact, and
        // it is also what `__Host-` requires of the name above.
        None,
        secure,
        max_age_s,
    )
}

/// One answer for every rejected handoff: a 401 on the errors contract, and
/// never a redirect. A cell that bounced the browser back toward the portal on
/// a token it would refuse again would loop it between two hosts forever.
fn handoff_refused() -> Response {
    no_store(errors::err_401(
        "this session token is not valid on this host",
    ))
}

/// `Cache-Control: no-store` + `Referrer-Policy: no-referrer`, for the two
/// responses whose request URL has a credential in it. The 303's own `Location`
/// is the next page the browser loads, and without the referrer policy that
/// page, and every subresource it pulls, is handed the token in a header.
fn no_store(mut resp: Response) -> Response {
    let h = resp.headers_mut();
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    h.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    resp
}

// ---------------------------------------------------------------------------
// Google OAuth
// ---------------------------------------------------------------------------

async fn google_start(
    State(st): State<St>,
    headers: HeaderMap,
    Query(q): Query<StartQuery>,
) -> Response {
    // Both halves, checked HERE and not only in the callback: without the
    // secret this flow cannot complete, and sending the caller out to Google
    // first turns a configuration error into a mystery round trip.
    let Some(cid) = st.cfg.google_client_id.clone() else {
        return errors::err_404("not_configured", "google login not configured");
    };
    if st.cfg.google_client_secret.is_none() {
        return errors::err_404("not_configured", "google login not configured");
    }
    let redirect_uri = match redirect_uri(&st, &headers, "google") {
        Some(u) => u,
        None => return err_500("public base url required (auth-host mode)"),
    };
    let next = safe_next(q.next.as_deref());
    let nonce = random_hex(24);
    let state = sign_state(state_key(), &nonce, &next, STATE_TTL_S);
    let mut params: Vec<(&str, &str)> = vec![
        ("client_id", &cid),
        ("redirect_uri", &redirect_uri),
        ("response_type", "code"),
        ("scope", "openid email profile"),
        ("access_type", "online"),
        ("include_granted_scopes", "true"),
        ("prompt", "select_account"),
        ("state", &state),
        ("nonce", &nonce),
    ];
    // With exactly one allowed domain, hint Google's account chooser at it. This
    // is UX, NOT a control: `hd` on the authorize URL is a suggestion the user
    // can ignore, and the enforcement lives in validate_google_claims.
    if let [only] = st.cfg.google_allowed_domains.as_slice() {
        params.push(("hd", only));
    }
    let url = format!("{GOOGLE_AUTHORIZE_URL}?{}", qs(&params));
    let bind = state_cookie(&st, &headers, &nonce, STATE_TTL_S as u64);
    redirect(StatusCode::FOUND, &url, Some(&bind))
}

async fn google_callback(
    State(st): State<St>,
    headers: HeaderMap,
    Query(q): Query<CallbackQuery>,
) -> Response {
    // Only carry a destination from a verified, browser-bound state. Expired
    // or foreign callbacks can retry from home, never from an untrusted URL.
    let next = q
        .state
        .as_deref()
        .and_then(|state| verify_state(state_key(), state))
        .filter(|(nonce, _)| state_bound(&st, &headers, nonce))
        .map(|(_, next)| next)
        .unwrap_or_else(|| "/".to_string());
    let browser = header_str(&headers, "accept").is_some_and(|v| v.contains("text/html"));
    let cancelled = q.error.as_deref() == Some("access_denied");
    let response = google_callback_result(State(st.clone()), headers, Query(q)).await;
    if browser {
        google_browser_response(&st, &next, cancelled, response).await
    } else {
        response
    }
}

// Keep the JSON error contract for non-browser clients. Browsers get the same
// status and a retryable sign-in page, without provider diagnostics or codes.
async fn google_browser_response(
    st: &St,
    next: &str,
    cancelled: bool,
    mut response: Response,
) -> Response {
    if !response.status().is_client_error() && !response.status().is_server_error() {
        return response;
    }
    let body = std::mem::replace(response.body_mut(), axum::body::Body::empty());
    let body = axum::body::to_bytes(body, 8192).await.unwrap_or_default();
    let error: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let message = match error.get("code").and_then(Value::as_str).unwrap_or("") {
        "invalid_state" => "Your sign-in attempt expired or belongs to another browser. Please try again.",
        "invalid_request" if cancelled => "Google sign-in was cancelled. You can try again or use your email and password.",
        "domain_not_allowed" => "This Google account is not allowed. Try your organization’s account or contact your administrator.",
        "not_provisioned" => "This Google account does not have access to QueenMQ. Try another account or contact your administrator.",
        "email_unverified" => "Verify your email address with Google before signing in.",
        "not_configured" => "Sign-in is currently unavailable. Contact your administrator.",
        _ => "We couldn’t complete Google sign-in. Please try again in a moment.",
    };
    *response.body_mut() = axum::body::Body::from(render_login(st, next, Some(message)));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    response.headers_mut().remove(header::CONTENT_LENGTH);
    no_store(response)
}

async fn google_callback_result(
    State(st): State<St>,
    headers: HeaderMap,
    Query(q): Query<CallbackQuery>,
) -> Response {
    let Some(cid) = st.cfg.google_client_id.clone() else {
        return errors::err_404("not_configured", "google login not configured");
    };
    let Some(secret) = st.cfg.google_client_secret.clone() else {
        return errors::err_404("not_configured", "google login not configured");
    };
    let Some(state) = q.state else {
        return err_400("invalid_state", "missing state");
    };
    let Some((nonce, next)) = verify_state(state_key(), &state) else {
        return err_400("invalid_state", "state failed verification");
    };
    if !state_bound(&st, &headers, &nonce) {
        return err_400("invalid_state", "state was not issued to this browser");
    }
    if let Some(e) = q.error {
        return err_400("invalid_request", &format!("provider returned error: {e}"));
    }
    let Some(code) = q.code else {
        return err_400("invalid_request", "missing authorization code");
    };
    let redirect_uri = match redirect_uri(&st, &headers, "google") {
        Some(u) => u,
        None => return err_500("public base url required (auth-host mode)"),
    };

    let tokens = match httpget::post_form(
        GOOGLE_TOKEN_URL,
        &[
            ("code", &code),
            ("client_id", &cid),
            ("client_secret", &secret),
            ("redirect_uri", &redirect_uri),
            ("grant_type", "authorization_code"),
        ],
        HTTP_TIMEOUT,
    )
    .await
    {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(target: "oauth", err = %e, "google token exchange failed");
            return errors::err_502("google token exchange failed");
        }
    };
    let Some(id_token) = tokens.get("id_token").and_then(|v| v.as_str()) else {
        return errors::err_502("google token response missing id_token");
    };

    let claims = match verify_google_id_token(id_token, &cid).await {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!(target: "oauth", err = %e, "google id_token verify failed");
            return err_400("invalid_request", "google id_token verification failed");
        }
    };
    let gid = match validate_google_claims(&claims, &nonce, &st.cfg.google_allowed_domains) {
        Ok(g) => g,
        Err(e) => {
            if matches!(e, ClaimErr::DomainNotAllowed) {
                tracing::warn!(
                    target: "oauth",
                    hd = claims.hd.as_deref().unwrap_or(""),
                    "google login refused: domain not in GOOGLE_ALLOWED_DOMAINS"
                );
            }
            return claim_err_response(e);
        }
    };

    finish_oauth(&st, &headers, "google", &gid.sub, &gid.email, &next).await
}

/// Verify a Google id_token's signature (RS256 against Google's JWKS, selected
/// by the header `kid`) and standard claims (issuer, audience = our client id,
/// exp). Returns the decoded claims for `validate_google_claims`.
async fn verify_google_id_token(id_token: &str, client_id: &str) -> Result<GoogleClaims, String> {
    let header = decode_header(id_token).map_err(|e| format!("id_token header: {e}"))?;
    let kid = header
        .kid
        .ok_or_else(|| "id_token missing kid".to_string())?;
    let jwks = google_jwks().await?;
    let (n, e) = find_rsa_key(&jwks, &kid).ok_or_else(|| "no matching jwks key".to_string())?;
    let key = DecodingKey::from_rsa_components(&n, &e).map_err(|e| format!("jwks key: {e}"))?;
    let mut v = Validation::new(Algorithm::RS256);
    v.algorithms = vec![Algorithm::RS256];
    v.set_issuer(&GOOGLE_ISSUERS);
    v.set_audience(&[client_id]);
    v.validate_exp = true;
    let data = decode::<GoogleClaims>(id_token, &key, &v).map_err(|e| format!("id_token: {e}"))?;
    Ok(data.claims)
}

/// Google's JWKS, cached `JWKS_TTL`. On a refresh failure a still-present stale
/// copy is reused (key rotation is slow; a transient fetch error shouldn't down
/// all logins).
async fn google_jwks() -> Result<Value, String> {
    static CACHE: OnceLock<Mutex<Option<(Instant, Value)>>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(None));
    if let Some((at, v)) = cache.lock().unwrap().as_ref() {
        if at.elapsed() < JWKS_TTL {
            return Ok(v.clone());
        }
    }
    match httpget::get_json(GOOGLE_JWKS_URL, HTTP_TIMEOUT).await {
        Ok(v) => {
            *cache.lock().unwrap() = Some((Instant::now(), v.clone()));
            Ok(v)
        }
        Err(e) => match cache.lock().unwrap().as_ref() {
            Some((_, v)) => {
                tracing::warn!(target: "oauth", err = %e, "google jwks refresh failed; using stale");
                Ok(v.clone())
            }
            None => Err(e),
        },
    }
}

fn find_rsa_key(jwks: &Value, kid: &str) -> Option<(String, String)> {
    for k in jwks.get("keys")?.as_array()? {
        if k.get("kid").and_then(|v| v.as_str()) == Some(kid)
            && k.get("kty").and_then(|v| v.as_str()) == Some("RSA")
        {
            let n = k.get("n")?.as_str()?.to_string();
            let e = k.get("e")?.as_str()?.to_string();
            return Some((n, e));
        }
    }
    None
}

#[derive(Deserialize)]
struct GoogleClaims {
    sub: Option<String>,
    email: Option<String>,
    email_verified: Option<Value>,
    nonce: Option<String>,
    /// Google Workspace hosted domain. Present only for Workspace accounts;
    /// absent for consumer (gmail.com) ones. Carried so the domain allowlist can
    /// be enforced — see `validate_google_claims`.
    hd: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
struct OidcIdentity {
    sub: String,
    email: String,
}

#[derive(Debug, PartialEq, Eq)]
enum ClaimErr {
    NonceMismatch,
    MissingSub,
    MissingEmail,
    EmailUnverified,
    DomainNotAllowed,
}

/// Pure OIDC claim check: nonce must match the signed-state nonce, sub + email
/// must be present, the email MUST be verified (`email_verified` accepted as
/// bool `true` or the string `"true"`, matching real Google payloads), and — when
/// `allowed_domains` is non-empty — the account must belong to one of those
/// domains.
///
/// The domain is taken from the `hd` claim OR from the email's own domain.
/// Either is Google-attested: `hd` is set for Workspace accounts, and a verified
/// email at a Workspace domain can only be issued by that Workspace. Accepting
/// both means a consumer account with a verified address at an allowed domain
/// still gets in, which is the behaviour operators expect from something spelled
/// "allowed domains".
///
/// An EMPTY list means no domain restriction. That is not the same as "open":
/// with auto-provision off, an identity that matches no existing user row is
/// rejected regardless. The list is what closes the door once auto-provision is
/// on.
fn validate_google_claims(
    claims: &GoogleClaims,
    expected_nonce: &str,
    allowed_domains: &[String],
) -> Result<OidcIdentity, ClaimErr> {
    match claims.nonce.as_deref() {
        Some(n) if n == expected_nonce => {}
        _ => return Err(ClaimErr::NonceMismatch),
    }
    let sub = claims
        .sub
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let Some(sub) = sub else {
        return Err(ClaimErr::MissingSub);
    };
    let email = claims
        .email
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let Some(email) = email else {
        return Err(ClaimErr::MissingEmail);
    };
    if !json_truthy(claims.email_verified.as_ref()) {
        return Err(ClaimErr::EmailUnverified);
    }
    let email = email.to_lowercase();
    if !allowed_domains.is_empty() {
        let hd = claims.hd.as_deref().unwrap_or("").trim().to_lowercase();
        let email_domain = email.rsplit_once('@').map(|(_, d)| d).unwrap_or("");
        let ok = allowed_domains.iter().any(|d| d == &hd)
            || allowed_domains.iter().any(|d| d == email_domain);
        if !ok {
            return Err(ClaimErr::DomainNotAllowed);
        }
    }
    Ok(OidcIdentity {
        sub: sub.to_string(),
        email,
    })
}

fn claim_err_response(e: ClaimErr) -> Response {
    match e {
        ClaimErr::NonceMismatch => err_400("invalid_state", "id_token nonce mismatch"),
        ClaimErr::MissingSub => err_400("invalid_request", "id_token missing subject"),
        ClaimErr::MissingEmail => err_400("invalid_request", "id_token missing email"),
        ClaimErr::EmailUnverified => {
            errors::err_403("email_unverified", "provider email is not verified")
        }
        // Deliberately does not echo the rejected domain: the caller already
        // knows which account they used, and the reply is reachable by anyone.
        ClaimErr::DomainNotAllowed => {
            errors::err_403("domain_not_allowed", "google account domain is not allowed")
        }
    }
}

/// `true` for JSON `true` or the string `"true"`; everything else (incl. absent,
/// `false`, `"false"`) is false.
fn json_truthy(v: Option<&Value>) -> bool {
    match v {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => s.eq_ignore_ascii_case("true"),
        _ => false,
    }
}

// ---------------------------------------------------------------------------
// GitHub OAuth (OAuth2 without OIDC)
// ---------------------------------------------------------------------------

async fn github_start(
    State(st): State<St>,
    headers: HeaderMap,
    Query(q): Query<StartQuery>,
) -> Response {
    // Both halves — see google_start.
    let Some(cid) = st.cfg.github_client_id.clone() else {
        return errors::err_404("not_configured", "github login not configured");
    };
    if st.cfg.github_client_secret.is_none() {
        return errors::err_404("not_configured", "github login not configured");
    }
    let redirect_uri = match redirect_uri(&st, &headers, "github") {
        Some(u) => u,
        None => return err_500("public base url required (auth-host mode)"),
    };
    let next = safe_next(q.next.as_deref());
    let nonce = random_hex(24);
    let state = sign_state(state_key(), &nonce, &next, STATE_TTL_S);
    let url = format!(
        "{GITHUB_AUTHORIZE_URL}?{}",
        qs(&[
            ("client_id", &cid),
            ("redirect_uri", &redirect_uri),
            ("scope", "user:email"),
            ("state", &state),
        ])
    );
    let bind = state_cookie(&st, &headers, &nonce, STATE_TTL_S as u64);
    redirect(StatusCode::FOUND, &url, Some(&bind))
}

async fn github_callback(
    State(st): State<St>,
    headers: HeaderMap,
    Query(q): Query<CallbackQuery>,
) -> Response {
    if let Some(e) = q.error {
        return err_400("invalid_request", &format!("provider returned error: {e}"));
    }
    let Some(cid) = st.cfg.github_client_id.clone() else {
        return errors::err_404("not_configured", "github login not configured");
    };
    let Some(secret) = st.cfg.github_client_secret.clone() else {
        return errors::err_404("not_configured", "github login not configured");
    };
    let Some(state) = q.state else {
        return err_400("invalid_state", "missing state");
    };
    let Some((nonce, next)) = verify_state(state_key(), &state) else {
        return err_400("invalid_state", "state failed verification");
    };
    if !state_bound(&st, &headers, &nonce) {
        return err_400("invalid_state", "state was not issued to this browser");
    }
    let Some(code) = q.code else {
        return err_400("invalid_request", "missing authorization code");
    };
    let redirect_uri = match redirect_uri(&st, &headers, "github") {
        Some(u) => u,
        None => return err_500("public base url required (auth-host mode)"),
    };

    let tokens = match httpget::post_form(
        GITHUB_TOKEN_URL,
        &[
            ("client_id", &cid),
            ("client_secret", &secret),
            ("code", &code),
            ("redirect_uri", &redirect_uri),
        ],
        HTTP_TIMEOUT,
    )
    .await
    {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(target: "oauth", err = %e, "github token exchange failed");
            return errors::err_502("github token exchange failed");
        }
    };
    let Some(access) = tokens.get("access_token").and_then(|v| v.as_str()) else {
        return errors::err_502("github token response missing access_token");
    };

    let auth = format!("Bearer {access}");
    let hdrs = [
        ("Authorization", auth.as_str()),
        ("User-Agent", "queen-proxy"),
        ("Accept", "application/vnd.github+json"),
    ];
    let user = match httpget::get_json_with_headers(GITHUB_USER_URL, &hdrs, HTTP_TIMEOUT).await {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(target: "oauth", err = %e, "github /user failed");
            return errors::err_502("github user lookup failed");
        }
    };
    let emails = match httpget::get_json_with_headers(GITHUB_EMAILS_URL, &hdrs, HTTP_TIMEOUT).await
    {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(target: "oauth", err = %e, "github /user/emails failed");
            return errors::err_502("github email lookup failed");
        }
    };

    let Some(email) = select_github_email(&emails) else {
        return errors::err_403(
            "email_unverified",
            "github account has no verified primary email",
        );
    };
    let Some(provider_id) = github_user_id(&user) else {
        return errors::err_502("github user response missing id");
    };

    finish_oauth(&st, &headers, "github", &provider_id, &email, &next).await
}

/// The verified primary email from GitHub's `/user/emails` array, lowercased.
/// None when there is no primary+verified entry (the only email we accept).
fn select_github_email(emails: &Value) -> Option<String> {
    for e in emails.as_array()? {
        let primary = e.get("primary").and_then(|v| v.as_bool()).unwrap_or(false);
        let verified = e.get("verified").and_then(|v| v.as_bool()).unwrap_or(false);
        if primary && verified {
            if let Some(addr) = e.get("email").and_then(|v| v.as_str()) {
                if !addr.trim().is_empty() {
                    return Some(addr.trim().to_lowercase());
                }
            }
        }
    }
    None
}

fn github_user_id(user: &Value) -> Option<String> {
    match user.get("id") {
        Some(Value::Number(n)) => Some(n.to_string()),
        Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// resolve / link / provision (shared by both providers)
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq)]
enum Resolution {
    Login(UserRef),
    Link(UserRef),
    Provision,
    Deny,
}

/// Pure resolution policy (mirrors proxy/src/google-auth.js `resolveUser`):
///   1. a linked identity → log in as that user;
///   2. else, for a *verified* email that matches an existing user → link;
///   3. else auto-provision only when enabled;
///   4. else deny.
fn decide_resolution(
    identity_hit: Option<UserRef>,
    email_hit: Option<UserRef>,
    email_verified: bool,
    autoprovision: bool,
) -> Resolution {
    if let Some(u) = identity_hit {
        return Resolution::Login(u);
    }
    if email_verified {
        if let Some(u) = email_hit {
            return Resolution::Link(u);
        }
    }
    if autoprovision {
        Resolution::Provision
    } else {
        Resolution::Deny
    }
}

enum ResolveErr {
    NoDb,
    NoTenant,
    NotProvisioned,
    Db(String),
}

async fn finish_oauth(
    st: &St,
    headers: &HeaderMap,
    provider: &str,
    provider_id: &str,
    email: &str,
    next: &str,
) -> Response {
    match resolve_oauth(st, provider, provider_id, email).await {
        Ok(user) => establish_session(st, headers, user, next).await,
        Err(ResolveErr::NotProvisioned) => errors::err_403(
            "not_provisioned",
            "no account for this identity (auto-provision disabled)",
        ),
        Err(ResolveErr::NoTenant) => {
            err_500("auto-provision enabled but QUEEN_PROXY_AUTOPROVISION_TENANT is unset/unknown")
        }
        Err(ResolveErr::NoDb) => err_500("identity store unavailable"),
        Err(ResolveErr::Db(e)) => {
            tracing::error!(target: "oauth", err = %e, "identity store error");
            errors::err_502("identity store error")
        }
    }
}

async fn resolve_oauth(
    st: &St,
    provider: &str,
    provider_id: &str,
    email: &str,
) -> Result<UserRef, ResolveErr> {
    if !st.store.is_some() {
        return Err(ResolveErr::NoDb);
    }
    let store = &st.store;
    let db = |e: web::WebError| ResolveErr::Db(e.to_string());
    // Verified email is guaranteed by both provider paths (Google
    // email_verified, GitHub primary+verified); pass it through explicitly.
    let email_verified = true;
    let autoprovision = std::env::var("QUEEN_PROXY_AUTOPROVISION")
        .map(|v| v == "true")
        .unwrap_or(false);

    let identity_hit = web::find_user_by_identity(store, provider, provider_id)
        .await
        .map_err(db)?;
    let email_hit = if email_verified {
        web::find_user_by_email(store, email).await.map_err(db)?
    } else {
        None
    };

    match decide_resolution(identity_hit, email_hit, email_verified, autoprovision) {
        Resolution::Login(u) => Ok(u),
        Resolution::Link(u) => {
            web::link_identity(store, &u, provider, provider_id, email)
                .await
                .map_err(db)?;
            record_op(
                st,
                u.tenant_id,
                u.user_id,
                "identity_linked",
                Some(u.user_id.to_string()),
                json!({ "provider": provider }),
            )
            .await;
            Ok(u)
        }
        Resolution::Provision => {
            let u = provision_user(
                st,
                email,
                provider,
                provider_id,
                &st.cfg.autoprovision_default_role,
            )
            .await?;
            record_op(
                st,
                u.tenant_id,
                u.user_id,
                "signup",
                Some(u.user_id.to_string()),
                json!({ "provider": provider, "email": email }),
            )
            .await;
            Ok(u)
        }
        Resolution::Deny => Err(ResolveErr::NotProvisioned),
    }
}

/// Auto-provision a brand-new OAuth user: pick the tenant named by
/// `QUEEN_PROXY_AUTOPROVISION_TENANT` (slug), then write the user, its
/// identity and the default role on every cluster of that tenant, all or
/// nothing (`store::web::provision_oauth_user`). The auth host is the
/// sanctioned direct writer of users/identities (PLAN §2), so this bypasses
/// the control-plane create_user writer to keep the identity row atomic
/// and record a single `signup` op.
///
/// Why every cluster: without the grant the account exists, the login
/// succeeds, /auth/me returns an empty `clusters` array and every call 403s —
/// which looks like a broken deploy rather than a permissions decision. It is
/// the only rule that needs no extra configuration and is correct on a
/// single-cluster cell, which is what a self-hosted proxy is. `role` is
/// validated at boot (config::CLUSTER_ROLES), so it cannot violate the CHECK.
async fn provision_user(
    st: &St,
    email: &str,
    provider: &str,
    provider_id: &str,
    default_role: &str,
) -> Result<UserRef, ResolveErr> {
    let tenant_slug = std::env::var("QUEEN_PROXY_AUTOPROVISION_TENANT")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let Some(tenant_slug) = tenant_slug else {
        return Err(ResolveErr::NoTenant);
    };

    let web::Provisioned { user, granted } = web::provision_oauth_user(
        &st.store,
        &tenant_slug,
        email,
        provider,
        provider_id,
        default_role,
    )
    .await
    .map_err(|e| match e {
        web::ProvisionError::NoTenant => ResolveErr::NoTenant,
        web::ProvisionError::Db(m) => ResolveErr::Db(m),
    })?;

    if granted == 0 {
        // Not an error: the tenant genuinely has no clusters yet. Say so, because
        // the symptom the user reports ("I can log in but everything is empty")
        // is identical to the bug this grant exists to prevent.
        tracing::warn!(
            target: "oauth",
            tenant = %tenant_slug,
            email = %email,
            "auto-provisioned a user but the tenant has no clusters to grant on"
        );
    } else {
        tracing::info!(
            target: "oauth",
            email = %email,
            role = %default_role,
            clusters = granted,
            "auto-provisioned user granted default role"
        );
    }
    Ok(user)
}

/// Append a `operations` audit row (actor = user, no cluster).
/// Best-effort: no store, an unreachable one, or a refused row is skipped,
/// never fatal to the login it records.
async fn record_op(
    st: &St,
    tenant_id: Uuid,
    actor_id: Uuid,
    action: &str,
    target: Option<String>,
    meta: Value,
) {
    if !st.store.is_some() {
        return;
    }
    let audit = web::Audit {
        tenant_id,
        cluster_id: None,
        actor: "user",
        actor_id: Some(actor_id),
        action,
        target,
        meta,
    };
    match web::record_operation(&st.store, &audit).await {
        Ok(()) => {}
        // The old path returned silently when the pool had no connection.
        Err(e) if e.is_unavailable() => {}
        Err(e) => {
            tracing::warn!(target: "oauth", action, err = %e, "record_operation failed (non-fatal)")
        }
    }
}

// ---------------------------------------------------------------------------
// signed state (anti-CSRF), next validation, redirect_uri
// ---------------------------------------------------------------------------

/// Process-wide HMAC key for signing OAuth `state`. Prefers a dedicated secret,
/// falls back to the JWT HS secret, else a random per-process key (fine for a
/// single instance; set the env for a load-balanced auth host).
fn state_key() -> &'static hmac::Key {
    static KEY: OnceLock<hmac::Key> = OnceLock::new();
    KEY.get_or_init(|| {
        let secret = std::env::var("QUEEN_PROXY_OAUTH_STATE_SECRET")
            .ok()
            .filter(|s| !s.is_empty())
            .or_else(|| {
                std::env::var("QUEEN_PROXY_JWT_SECRET")
                    .ok()
                    .filter(|s| !s.is_empty())
            })
            .map(String::into_bytes)
            .unwrap_or_else(|| {
                let mut b = [0u8; 32];
                OsRng.fill_bytes(&mut b);
                b.to_vec()
            });
        hmac::Key::new(hmac::HMAC_SHA256, &secret)
    })
}

/// Compact signed token `base64url(payload).base64url(hmac)` carrying the OAuth
/// nonce + validated `next` + expiry. Not a JWT — no header, single fixed alg.
fn sign_state(key: &hmac::Key, nonce: &str, next: &str, ttl_s: i64) -> String {
    let payload = json!({ "n": nonce, "x": next, "e": now_secs() + ttl_s }).to_string();
    let p = B64_URL.encode(payload.as_bytes());
    let tag = hmac::sign(key, p.as_bytes());
    let s = B64_URL.encode(tag.as_ref());
    format!("{p}.{s}")
}

/// Verify a state token: constant-time HMAC check, then expiry. Returns
/// `(nonce, next)`; `next` is re-validated for open-redirect safety (defense in
/// depth). Any tamper, bad base64, wrong signature, or expiry → None.
fn verify_state(key: &hmac::Key, token: &str) -> Option<(String, String)> {
    let (p, s) = token.split_once('.')?;
    let sig = B64_URL.decode(s).ok()?;
    hmac::verify(key, p.as_bytes(), &sig).ok()?;
    let raw = B64_URL.decode(p).ok()?;
    let v: Value = serde_json::from_slice(&raw).ok()?;
    if now_secs() > v.get("e")?.as_i64()? {
        return None;
    }
    let nonce = v.get("n")?.as_str()?.to_string();
    let next_raw = v.get("x")?.as_str()?.to_string();
    let next = if is_safe(&next_raw) {
        next_raw
    } else {
        "/".to_string()
    };
    Some((nonce, next))
}

/// Anti open-redirect: accept only same-origin relative paths. Rejects `//host`
/// (protocol-relative), `/\host` (some browsers normalize `\`→`/`), any
/// scheme (`://`), and control chars. Anything else falls back to `/`.
fn safe_next(next: Option<&str>) -> String {
    match next {
        Some(n) if is_safe(n) => n.to_string(),
        _ => "/".to_string(),
    }
}

/// `pub(crate)` for webapp.rs, which validates its own `next` before building
/// the login redirect — same rule, one implementation.
pub(crate) fn is_safe(n: &str) -> bool {
    n.starts_with('/')
        && !n.starts_with("//")
        && !n.starts_with("/\\")
        && !n.contains("://")
        && !n.bytes().any(|b| b < 0x20)
}

/// The OAuth callback base for `provider`. In auth-host mode the public base URL
/// is mandatory (providers forbid wildcard callbacks → one pinned host, PLAN
/// §9); otherwise prefer the configured public URL, else derive from the request
/// (X-Forwarded-Proto + Host).
fn redirect_uri(st: &St, headers: &HeaderMap, provider: &str) -> Option<String> {
    let base = if let Some(u) = &st.cfg.public_base_url {
        u.trim_end_matches('/').to_string()
    } else if st.cfg.auth_host_mode {
        return None;
    } else {
        let proto = header_str(headers, "x-forwarded-proto").unwrap_or("http");
        let host = header_str(headers, "host")?;
        format!("{proto}://{host}")
    };
    Some(format!("{base}/auth/{provider}/callback"))
}

// ---------------------------------------------------------------------------
// cookies, client ip, throttle
// ---------------------------------------------------------------------------

/// Secure flag: set when the edge terminated TLS (X-Forwarded-Proto=https) or a
/// cookie Domain is configured (cloud is always HTTPS behind Cloudflare).
///
/// `pub(crate)` because it also picks which of the two cell-cookie names a
/// request is read under (`auth::cell_cookie_name_of`): the name a session is
/// SET under and the name it is READ under must be derived the same way, or a
/// handoff would set a cookie nothing ever looks for.
pub(crate) fn cookie_is_secure(st: &St, headers: &HeaderMap) -> bool {
    st.cfg.cookie_domain.is_some()
        || header_str(headers, "x-forwarded-proto")
            .map(|v| v.eq_ignore_ascii_case("https"))
            .unwrap_or(false)
}

/// The one place a session cookie's attributes are spelled out. Pure, so the
/// handoff's shorter-lived cookie is the same cookie with a different Max-Age
/// rather than a second format string that can drift from this one.
fn build_session_cookie(
    name: &str,
    value: &str,
    domain: Option<&str>,
    secure: bool,
    max_age_s: u64,
) -> String {
    let mut c = format!("{name}={value}; Path=/; HttpOnly; SameSite=Lax; Max-Age={max_age_s}");
    if let Some(dom) = domain {
        c.push_str(&format!("; Domain={dom}"));
    }
    if secure {
        c.push_str("; Secure");
    }
    c
}

/// The cookie that binds an OAuth flow to the browser that started it: the
/// start sets it to the state's nonce, the callback requires it. Without it a
/// signed state is a bearer value, and a callback URL carrying someone else's
/// code and state logs this browser into THEIR account (login CSRF).
/// Host-only, and `__Host-` when secure; `SameSite=Lax` so the provider's
/// top-level redirect back carries it.
fn state_cookie_name(st: &St, secure: bool) -> String {
    if secure {
        format!("__Host-{}_oauth", st.cfg.cookie_name)
    } else {
        format!("{}_oauth", st.cfg.cookie_name)
    }
}

fn state_cookie(st: &St, headers: &HeaderMap, nonce: &str, max_age_s: u64) -> String {
    let secure = cookie_is_secure(st, headers);
    build_session_cookie(
        &state_cookie_name(st, secure),
        nonce,
        None,
        secure,
        max_age_s,
    )
}

fn state_bound(st: &St, headers: &HeaderMap, nonce: &str) -> bool {
    cookie_carries(
        &state_cookie_name(st, cookie_is_secure(st, headers)),
        headers,
        nonce,
    )
}

fn cookie_carries(name: &str, headers: &HeaderMap, nonce: &str) -> bool {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|raw| raw.split(';'))
        .filter_map(|kv| kv.split_once('='))
        .any(|(k, v)| k.trim() == name && !nonce.is_empty() && v.trim() == nonce)
}

fn session_cookie(st: &St, headers: &HeaderMap, token: &str) -> String {
    build_session_cookie(
        &st.cfg.cookie_name,
        token,
        st.cfg.cookie_domain.as_deref(),
        cookie_is_secure(st, headers),
        st.cfg.jwt_ttl_s,
    )
}

/// BOTH `Set-Cookie` lines a logout emits: the fleet cookie, and the
/// cell-scoped one this host may have set when it adopted a console handoff.
///
/// Together, deliberately. The cell cookie is the credential the reader
/// PREFERS on this host (`auth::read_session_cookie`), so a logout that cleared
/// only the fleet cookie would leave the console it established still open in
/// the same browser — the visible half of the session gone and the load-bearing
/// half untouched.
fn clear_cookies(st: &St, headers: &HeaderMap) -> [String; 2] {
    clear_cookie_pair(
        &st.cfg.cookie_name,
        st.cfg.cookie_domain.as_deref(),
        cookie_is_secure(st, headers),
    )
}

/// The pair on its own, for the same reason `handoff_cookie` is pure.
fn clear_cookie_pair(fleet_name: &str, fleet_domain: Option<&str>, secure: bool) -> [String; 2] {
    [
        build_session_cookie(fleet_name, "", fleet_domain, secure, 0),
        handoff_cookie(fleet_name, "", secure, 0),
    ]
}

/// The session token THIS BROWSER presents to THIS host, read under the one
/// precedence every surface shares (`auth::read_session_cookie`): the
/// cell-scoped cookie a console handoff established here, else the fleet
/// cookie. Endpoints that describe or end the browser's session — `/auth/me`,
/// `/auth/session-token`, logout's revoke — must all see the same one it
/// authenticates with, or a console opened by handoff would be a session
/// `/auth/me` reports as absent and logout leaves running.
fn presented_session(st: &St, headers: &HeaderMap) -> Option<String> {
    crate::auth::read_session_cookie(&st.cfg.cookie_name, cookie_is_secure(st, headers), headers)
}

/// Client IP for the login throttle: leftmost X-Forwarded-For, else X-Real-IP,
/// else a shared "unknown" bucket. Only reached without the W7 edge, which
/// resolves the peer itself.
fn client_ip(headers: &HeaderMap) -> String {
    if let Some(xff) = header_str(headers, "x-forwarded-for") {
        if let Some(first) = xff.split(',').next() {
            let ip = first.trim();
            if !ip.is_empty() {
                return ip.to_string();
            }
        }
    }
    if let Some(xr) = header_str(headers, "x-real-ip") {
        if !xr.trim().is_empty() {
            return xr.trim().to_string();
        }
    }
    "unknown".to_string()
}

struct AttemptBucket {
    count: u32,
    window_start: Instant,
}

/// Per-IP fixed-window login throttle. Ok when under cap; Err(retry_after_s)
/// once LOGIN_MAX is reached inside LOGIN_WINDOW. Process-local (one proxy per
/// cell, PLAN §2) — no shared store needed.
fn throttle(ip: &str) -> Result<(), u64> {
    static BUCKETS: OnceLock<Mutex<HashMap<String, AttemptBucket>>> = OnceLock::new();
    let buckets = BUCKETS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut map = buckets.lock().unwrap();
    let now = Instant::now();
    if map.len() > 100_000 {
        map.retain(|_, b| now.duration_since(b.window_start) < LOGIN_WINDOW);
    }
    let b = map.entry(ip.to_string()).or_insert(AttemptBucket {
        count: 0,
        window_start: now,
    });
    if now.duration_since(b.window_start) >= LOGIN_WINDOW {
        b.count = 0;
        b.window_start = now;
    }
    if b.count >= LOGIN_MAX {
        let elapsed = now.duration_since(b.window_start).as_secs();
        return Err(LOGIN_WINDOW.as_secs().saturating_sub(elapsed).max(1));
    }
    b.count += 1;
    Ok(())
}

// ---------------------------------------------------------------------------
// small response / encoding helpers
// ---------------------------------------------------------------------------

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

fn role_str(r: Role) -> &'static str {
    match r {
        Role::Admin => "admin",
        Role::Producer => "producer",
        Role::Consumer => "consumer",
        Role::Viewer => "viewer",
    }
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn random_hex(n: usize) -> String {
    let mut b = vec![0u8; n];
    OsRng.fill_bytes(&mut b);
    hex::encode(b)
}

fn html(status: StatusCode, body: String) -> Response {
    (status, Html(body)).into_response()
}

fn json_response(status: StatusCode, value: Value) -> Response {
    let mut resp = (status, value.to_string()).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    resp
}

fn err_400(code: &str, msg: &str) -> Response {
    errors::json_error(StatusCode::BAD_REQUEST, code, msg)
}

fn err_500(msg: &str) -> Response {
    errors::json_error(StatusCode::INTERNAL_SERVER_ERROR, "internal", msg)
}

/// A login that cannot be served because this proxy holds no signer.
///
/// 503 + a message that names the variables, not a bare 500 "internal": a
/// proxy with a user store and no JWT material boots on purpose (config::jwt_boot —
/// it is the API-key-only shape), so this is a CONFIGURATION answer, not a
/// crash, and the operator reading it is the one who can fix it. The boot
/// warning says the same thing; this is what anyone who never reads the boot
/// log gets instead.
fn err_no_signer() -> Response {
    errors::json_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "not_configured",
        "this proxy has no JWT signer, so it cannot issue sessions: set QUEEN_PROXY_JWT_SECRET \
         (HS256) or QUEEN_PROXY_JWT_ED25519_PEM (Ed25519) and restart it",
    )
}

fn redirect(status: StatusCode, location: &str, set_cookie: Option<&str>) -> Response {
    let mut resp = status.into_response();
    let h = resp.headers_mut();
    if let Ok(v) = HeaderValue::from_str(location) {
        h.insert(header::LOCATION, v);
    }
    if let Some(c) = set_cookie {
        if let Ok(v) = HeaderValue::from_str(c) {
            h.insert(header::SET_COOKIE, v);
        }
    }
    resp
}

/// Percent-encode one query/form component (unreserved chars pass through).
/// `pub(crate)` for webapp.rs's login redirect.
pub(crate) fn pct(s: &str) -> String {
    let mut out = String::new();
    for &b in s.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn qs(params: &[(&str, &str)]) -> String {
    let mut out = String::new();
    for (i, (k, v)) in params.iter().enumerate() {
        if i > 0 {
            out.push('&');
        }
        out.push_str(&pct(k));
        out.push('=');
        out.push_str(&pct(v));
    }
    out
}

fn esc(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#x27;")
}

/// Which OAuth providers this instance can actually complete a login with, in
/// the order the sign-in page lists them.
///
/// BOTH halves of the credential are required, not just the client id. The
/// callback needs the secret to exchange the code (`google_callback` /
/// `github_callback` 404 `not_configured` without it), so an instance with an
/// id and no secret would otherwise render a button that sends the user all
/// the way out to the provider and 404s them on the way back. A provider we
/// cannot finish is a provider we do not offer.
///
/// A provider missing here is a provider this deployment did not configure —
/// `GOOGLE_CLIENT_ID` + `GOOGLE_CLIENT_SECRET`, `GITHUB_CLIENT_ID` +
/// `GITHUB_CLIENT_SECRET` (proxy/src/config.rs). Nothing is hidden by
/// accident: with neither set, the page is local login only, which is what a
/// dev cell looks like.
fn configured_providers(st: &St) -> Vec<(&'static str, &'static str)> {
    provider_list(
        st.cfg.google_client_id.is_some(),
        st.cfg.google_client_secret.is_some(),
        st.cfg.github_client_id.is_some(),
        st.cfg.github_client_secret.is_some(),
    )
}

/// The rule on its own, so it can be tested without building a `Config` and a
/// connection pool.
fn provider_list(
    google_id: bool,
    google_secret: bool,
    github_id: bool,
    github_secret: bool,
) -> Vec<(&'static str, &'static str)> {
    let mut out = Vec::new();
    if google_id && google_secret {
        out.push(("google", "Google"));
    }
    if github_id && github_secret {
        out.push(("github", "GitHub"));
    }
    out
}

/// What the sign-in panel can honestly offer on this host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SignIn {
    /// This proxy issues its own sessions: the email/password form, plus any
    /// provider button it can actually complete.
    Here,
    /// Verify-only host. It accepts sessions the auth host minted and issues
    /// none, so the page explains where sign-in happens instead.
    Elsewhere,
}

/// Which of the two surfaces this host can serve, decided from what it can DO
/// with a session token rather than from which knob is set (the same rule
/// `config::jwt_boot` classifies by).
///
/// VERIFY-ONLY IS EXACTLY `can_verify && !can_mint`: a public key and no signer,
/// `config::JwtMode::VerifyOnly`. A verify-only host that cannot verify never
/// reaches this page at all, because the boot gate refuses to start it.
///
/// Measured on a Queen Cloud cell (2026-08-28): the page rendered its form, and
/// every submission it invited reached `establish_session`, which answers 503
/// "no JWT signer" because minting is precisely what this host is deployed not
/// to do. The OAuth buttons are the same dead end one redirect later, since both
/// callbacks end in `establish_session` too, so the whole panel is withheld
/// rather than the form alone.
///
/// The OTHER host that cannot mint, the one with no JWT material at all, KEEPS
/// THE FORM. It is the API-key-only proxy `config::jwt_boot` warns about instead
/// of refusing: nothing mints its sessions anywhere, so there is no control
/// plane to send anyone to, and the 503 its form produces names the two
/// variables to set (`err_no_signer`), which is the answer its operator needs.
///
/// A data-plane proxy holding the same public key with NO user store behind it
/// (`JwtMode::NoIdentity`, which is a classification of the user table rather
/// than of the key material) lands on the notice too, and that is right: it
/// verifies the auth host's sessions exactly like a cell does, and a form there
/// could not resolve a user even if a signer existed.
fn sign_in_surface(can_mint: bool, can_verify: bool) -> SignIn {
    if can_verify && !can_mint {
        SignIn::Elsewhere
    } else {
        SignIn::Here
    }
}

/// Minimal self-contained sign-in page, in whichever of its two forms this host
/// can serve: the email/password form with the provider buttons it can complete
/// (`next` carried through as a hidden field and on those links), or, on a
/// verify-only host, the notice that says where sign-in happens instead. Sober
/// inline CSS either way.
fn render_login(st: &St, next: &str, error: Option<&str>) -> String {
    login_html(
        sign_in_surface(st.keys.can_mint(), st.keys.can_verify()),
        &configured_providers(st),
        st.cfg
            .auth_portal_url
            .as_deref()
            .map(|u| (u, st.cfg.auth_portal_label.as_str())),
        next,
        error,
    )
}

/// The page itself, with every input already resolved: rendered from plain
/// values so both surfaces can be exercised without building a `Config` and a
/// connection pool, the way `provider_list` is.
///
/// `portal` is the operator's sign-in URL and its link text, and only the
/// `Elsewhere` panel has anywhere to put them.
fn login_html(
    sign_in: SignIn,
    providers: &[(&str, &str)],
    portal: Option<(&str, &str)>,
    next: &str,
    error: Option<&str>,
) -> String {
    let next_e = esc(next);
    let next_q = pct(next);
    let err_html = match error {
        Some(e) => format!(
            "<div class=\"err\" role=\"alert\" tabindex=\"-1\">{}</div>",
            esc(e)
        ),
        None => String::new(),
    };
    let panel = match sign_in {
        SignIn::Here => {
            let mut buttons = String::new();
            for (slug, label) in providers {
                let (class, icon) = if *slug == "google" {
                    // https://developers.google.com/static/identity/images/g-logo.png
                    // Embedded because the app's static routes require a session.
                    let logo = B64.encode(include_bytes!("assets/google-g.png"));
                    ("oauth oauth-google", format!("<img src=\"data:image/png;base64,{logo}\" width=\"20\" height=\"20\" alt=\"\">"))
                } else {
                    ("oauth", String::new())
                };
                buttons.push_str(&format!(
                    "<a class=\"{class}\" data-provider=\"{label}\" href=\"/auth/{slug}?next={next_q}\">{icon}<span>Continue with {label}</span></a>"
                ));
            }
            let divider = if buttons.is_empty() {
                String::new()
            } else {
                format!("<div class=\"providers\">{buttons}</div><div class=\"sep\">or sign in with email</div>")
            };
            let autofocus = if providers.is_empty() && error.is_none() {
                " autofocus"
            } else {
                ""
            };
            format!(
                "{divider}<form method=\"post\" action=\"/auth/login\">\
<input type=\"hidden\" name=\"next\" value=\"{next_e}\">\
<label class=\"field\"><span>Email</span>\
<input id=\"email\" name=\"email\" type=\"email\" autocomplete=\"username\" autocapitalize=\"none\" spellcheck=\"false\" placeholder=\"you@company.com\" required{autofocus}></label>\
<div class=\"field\"><label for=\"password\">Password</label><div class=\"password-field\">\
<input id=\"password\" name=\"password\" type=\"password\" autocomplete=\"current-password\" required>\
<button class=\"password-toggle\" type=\"button\" aria-controls=\"password\" aria-label=\"Show password\" aria-pressed=\"false\" hidden>Show</button></div></div>\
<button class=\"submit\" type=\"submit\">Sign in with email</button></form>\
<p class=\"sign-in-status\" role=\"status\" aria-live=\"polite\" hidden></p>"
            )
        }
        // No `next` on the link: it names a path on THIS host, and the portal is
        // a different service that has no use for it.
        SignIn::Elsewhere => {
            let link = match portal {
                Some((url, label)) => {
                    format!(
                        "<a class=\"oauth\" href=\"{}\">{}</a>",
                        esc(url),
                        esc(label)
                    )
                }
                None => String::new(),
            };
            format!(
                "<p class=\"note\">This host verifies sessions but does not issue them. \
Sign in through the control plane that operates it, then return here.</p>{link}"
            )
        }
    };
    let favicon = favicon_data_uri();
    let mark = match wordmark_svg() {
        "" => "<span class=\"word\">queenmq</span>".to_string(),
        svg => format!("<span class=\"mark\" role=\"img\" aria-label=\"QueenMQ\">{svg}</span>"),
    };
    format!(
        "<!doctype html><html lang=\"en\" data-theme=\"soft\"><head><meta charset=\"utf-8\">\
<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\
<meta name=\"theme-color\" content=\"#2b2b2b\">\
<title>Sign in · QueenMQ</title>\
<link rel=\"icon\" type=\"image/svg+xml\" href=\"{favicon}\">\
<link rel=\"preconnect\" href=\"https://fonts.googleapis.com\">\
<link rel=\"preconnect\" href=\"https://fonts.gstatic.com\" crossorigin>\
<link href=\"https://fonts.googleapis.com/css2?family=Google+Sans:wght@500&amp;family=Inter:wght@100..900&amp;family=Jost:wght@500&amp;display=swap\" rel=\"stylesheet\">\
<script>{SIGN_IN_THEME}</script><style>{SIGN_IN_CSS}</style></head><body><main class=\"sign\">\
<div class=\"brand\">{mark}</div>\
<div class=\"card\"><div class=\"card-header\"><h1>Welcome to QueenMQ</h1><p>Sign in to your account to continue.</p></div>\
<div class=\"card-body\">{err_html}{panel}</div></div>\
<p class=\"help\">Need access? Contact your administrator.</p></main><script>{SIGN_IN_SCRIPT}</script></body></html>"
    )
}

/// The console's theme, picked the way `app/src/console/useLook.js` picks it,
/// before the first paint: the one its theme menu saved in this browser (dark,
/// soft, light or the system's). With none saved it is soft, or light when the
/// console before 2026-10-31 was told to be light (its `queen-theme`). This
/// page and the SPA are one origin, so they read the same keys, and signing out
/// of a light console lands on a light page. A phone's address bar takes the
/// ground's tone, as the console's does.
///
/// The `<html>` tag already says `soft`, so the page has the console's
/// first-visit theme without JavaScript too; the script only changes it.
const SIGN_IN_THEME: &str = "(function(){var l={},t;\
try{l=JSON.parse(localStorage.getItem('queen-console-look')||'{}')||{}}catch(e){}t=l.theme;\
if(t!=='dark'&&t!=='soft'&&t!=='light'&&t!=='system'){t='soft';\
try{if(localStorage.getItem('queen-theme')==='light')t='light'}catch(e){}}\
if(t==='system'){t='dark';try{if(window.matchMedia('(prefers-color-scheme: light)').matches)t='light'}catch(e){}}\
var r=document.documentElement,b=document.querySelector('meta[name=\"theme-color\"]');\
r.dataset.theme=t;r.style.colorScheme=t==='light'?'light':'dark';\
if(b)b.setAttribute('content',{dark:'#1f1f1f',soft:'#2b2b2b',light:'#ececec'}[t])})();";

// Progressive enhancement: both sign-in methods work without JavaScript.
// Reset pending UI on pageshow, including when Back restores the page from BFCache.
const SIGN_IN_SCRIPT: &str = r#"(function(){
var form=document.querySelector('form'),toggle=document.querySelector('.password-toggle');
var password=document.getElementById('password'),status=document.querySelector('.sign-in-status');
var links=document.querySelectorAll('[data-provider]'),pending=false;
if(toggle&&password){toggle.hidden=false;toggle.addEventListener('click',function(){
var show=password.type==='password';password.type=show?'text':'password';
toggle.textContent=show?'Hide':'Show';toggle.setAttribute('aria-label',show?'Hide password':'Show password');
toggle.setAttribute('aria-pressed',String(show));});}
function busy(message){pending=true;if(status){status.hidden=false;status.textContent=message;}
links.forEach(function(link){link.setAttribute('aria-disabled','true');});
if(form){form.setAttribute('aria-busy','true');form.querySelector('[type=submit]').disabled=true;}}
links.forEach(function(link){link.addEventListener('click',function(event){
if(event.metaKey||event.ctrlKey||event.shiftKey||event.altKey||event.button!==0)return;
if(pending){event.preventDefault();return;}busy('Opening '+link.dataset.provider+'…');});});
if(form)form.addEventListener('submit',function(event){if(pending){event.preventDefault();return;}
busy('Signing in…');form.querySelector('[type=submit]').textContent='Signing in…';});
window.addEventListener('pageshow',function(){pending=false;
links.forEach(function(link){link.removeAttribute('aria-disabled');});
if(form){form.removeAttribute('aria-busy');var submit=form.querySelector('[type=submit]');
submit.disabled=false;submit.textContent='Sign in with email';}
if(status){status.hidden=true;status.textContent='';}
if(password&&toggle){password.type='password';toggle.textContent='Show';
toggle.setAttribute('aria-label','Show password');toggle.setAttribute('aria-pressed','false');}});
var error=document.querySelector('[role=alert]');if(error)error.focus();
})();"#;

/// The sign-in page's stylesheet. The page is plain server-rendered HTML: it
/// exists BEFORE the SPA (and, under mandatory auth, before any of its assets
/// are reachable), so it cannot import the console's stylesheet. It restates
/// it instead: the console's tokens in its three themes, and its parts (a
/// field, the primary button, the second button, a failure's red ring), with
/// more room for the standalone sign-in card.
///
/// THE TOKENS ARE A COPY BY NECESSITY, NOT BY CHOICE. The three blocks here
/// repeat those of app/src/styles/tokens.css, value for value;
/// `the_sign_in_tokens_are_the_consoles` fails when one of them drifts.
///
/// The console's two rules hold here too. The frame has a tone and the page has
/// lines: the ground is the frame's tone (`--side`), and the card is a page on
/// it, in the page's own colour inside one line. Colour says one thing: yellow
/// lives in the logo only, the one action is the ink on the page, and red is the
/// ring beside a failed sign-in, never its words. Google's button keeps its
/// official light palette and logo in every theme.
///
/// What is this page's own: the buttons run the width of the card, since they
/// are its one action and its provider choices, not a row at the foot of a
/// dialog; fields and buttons are 44 px tall, for a finger on a phone; an
/// autofilled field keeps the field's surface, where a browser would paint its
/// own blue over the two fields this page has; and the error, which the script
/// focuses so that it is read out, draws no focus ring, since no key goes
/// there. The heading is set in Futura, or Jost where there is none (the
/// console's own two, but its Jost is out of reach here).
///
/// The brand is the logo the README shows, the box and then the word,
/// centred over the card. Its stem is the ground showing through the box, so
/// `.brand` gives it the ground's tone as its `--bg`.
const SIGN_IN_CSS: &str = "\
:root{--bg:#181818;--side:#1f1f1f;--rule:#363636;--ink:#ebebeb;--ink2:#ababab;--ink3:#919191;\
--line:rgba(255,255,255,.07);--ctl2:#2a2a2a;--hover:rgba(255,255,255,.05);--red:#ef6553;--inner:8px;\
--text:'Inter',ui-sans-serif,system-ui,-apple-system,sans-serif;color-scheme:dark}\
:root[data-theme='soft']{--bg:#202020;--side:#2b2b2b;--rule:#414141;--ink:#f3f3f3;--ink2:#bdbdbd;--ink3:#a1a1a1;\
--line:rgba(255,255,255,.08);--ctl2:#363636;--hover:rgba(255,255,255,.06);--red:#f26a59;color-scheme:dark}\
:root[data-theme='light']{--bg:#ffffff;--side:#ececec;--rule:#d4d4d4;--ink:#1c1c1c;--ink2:#555555;--ink3:#646464;\
--line:rgba(20,20,20,.075);--ctl2:#f1f1f1;--hover:rgba(20,20,20,.045);--red:#c4381f;color-scheme:light}\
*{box-sizing:border-box}\
html,body{background:var(--side)}\
body{margin:0;min-height:100vh;min-height:100dvh;display:flex;align-items:center;justify-content:center;\
padding:24px;font:400 13.5px/1.5 var(--text);font-feature-settings:'cv11' 1;-webkit-font-smoothing:antialiased;\
text-rendering:optimizeLegibility;color:var(--ink)}\
::selection{background:var(--rule)}\
:focus-visible{outline:2px solid var(--ink3);outline-offset:2px}\
.sign{width:100%;max-width:400px}\
.brand{--bg:var(--side);display:flex;justify-content:center;margin-bottom:28px}\
.mark svg{display:block;height:40px;max-width:100%;width:auto}\
h1,.word{margin:0;font:500 18px/1.25 Futura,Jost,'Futura PT',ui-sans-serif,system-ui,sans-serif}\
.card{background:var(--bg);box-shadow:0 0 0 1px var(--rule)}\
.card-header{padding:26px 28px 0;text-align:center}\
.card-header p{margin:6px 0 0;color:var(--ink2)}\
.card-body{padding:22px 28px 28px}\
.card-body,form{display:grid;gap:16px}\
.field{display:grid;gap:7px}\
.providers{display:grid;gap:8px}\
.field span,.field label{font-weight:500}\
input{width:100%;min-height:44px;padding:10px 14px;border:0;border-radius:var(--inner);appearance:none;\
font:inherit;font-size:15px;background:var(--ctl2);color:var(--ink)}\
input:focus{outline:0;box-shadow:inset 0 0 0 2px var(--ink3)}\
input:-webkit-autofill{-webkit-text-fill-color:var(--ink);caret-color:var(--ink);\
box-shadow:0 0 0 100px var(--ctl2) inset}\
input:-webkit-autofill:focus{box-shadow:inset 0 0 0 2px var(--ink3),0 0 0 100px var(--ctl2) inset}\
input:autofill{filter:none}\
input::placeholder{color:var(--ink3);opacity:1}\
.submit,.oauth{display:flex;align-items:center;justify-content:center;gap:10px;width:100%;min-height:44px;\
padding:10px 14px;border:0;border-radius:var(--inner);font:inherit;font-weight:500;text-decoration:none;\
cursor:pointer;background:var(--ctl2);color:var(--ink)}\
.submit{margin-top:4px;background:var(--ink);color:var(--bg)}\
.submit:hover,.oauth:hover{filter:brightness(1.08)}\
:root[data-theme='light'] .submit:hover,:root[data-theme='light'] .oauth:hover,.oauth-google:hover{filter:brightness(.97)}\
.oauth-google{background:#fff;color:#1f1f1f;box-shadow:inset 0 0 0 1px #747775;\
font-family:'Google Sans',var(--text);letter-spacing:.25px}\
.oauth-google img{object-fit:contain;flex-shrink:0}\
.submit:disabled,.oauth[aria-disabled=true]{opacity:.65;cursor:wait;filter:none}\
.password-field{position:relative;display:flex;align-items:center}\
.password-field:has(.password-toggle:not([hidden])) input{padding-right:68px}\
.password-toggle{position:absolute;right:4px;min-height:36px;padding:6px 10px;border:0;border-radius:6px;\
font:inherit;font-size:12px;font-weight:500;background:transparent;color:var(--ink2);cursor:pointer}\
.password-toggle:hover{color:var(--ink);background:var(--hover)}\
[hidden]{display:none!important}\
.sep{display:flex;align-items:center;gap:10px;color:var(--ink3);font-size:12px;line-height:1}\
.sep:before,.sep:after{content:'';flex:1;height:1px;background:var(--line)}\
.err{display:flex;gap:9px;padding:11px 14px;border-radius:var(--inner);background:var(--ctl2);line-height:1.45}\
.err:before{content:'';flex:none;width:11px;height:11px;margin-top:4px;border:2.6px solid var(--red);border-radius:50%}\
.err:focus{outline:0}\
.note{margin:0;color:var(--ink2)}\
.help{margin:20px 0 0;text-align:center;color:var(--ink3);font-size:12px}\
.sign-in-status{margin:0;text-align:center;color:var(--ink2);font-size:12px}\
@media(max-width:480px){body{padding:24px 16px}.card-header{padding:24px 20px 0}.card-body{padding:20px 20px 24px}input{font-size:16px}}";

/// The brand: the README's logo, the box and the word "queenmq", as SVG
/// markup (`app/public/queen-wordmark.svg`, written by
/// `assets/redesign/src/web.py` with the console's other brand files), pulled
/// out of the embedded webapp, so replacing it (+ `npm run build`) updates this
/// page too.
///
/// It is inlined rather than linked for two reasons. webapp.rs's gate is
/// deliberately absolute — not one byte without a live session — so a plain
/// `<img src="/queen-wordmark.svg">` here would 302 back to this very page. And
/// its box and letters are `currentColor` and the sunflower's stem is filled
/// with `--bg`, which the page sets to the ground it stands on: inline, the box
/// is dark with the ground showing through it on a light page and light on a
/// dark one, so one file serves every theme.
///
/// Empty when the webapp is not built. The page then spells the name in plain
/// type rather than showing nothing; `the_login_brand_is_embedded` fails the
/// build long before that reaches anyone.
fn wordmark_svg() -> &'static str {
    static SVG: OnceLock<String> = OnceLock::new();
    SVG.get_or_init(|| {
        crate::webapp::embedded_asset(BRAND_WORDMARK)
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .map(|svg| svg.trim().to_string())
            .unwrap_or_default()
    })
}

/// The tab icon: the webapp's own favicon, the logo's box as vector
/// (`assets/redesign/favicon/favicon.svg`). Its box follows the viewer's
/// colour scheme, so it reads on a light or a dark tab strip without a second
/// file.
fn favicon_data_uri() -> &'static str {
    static URI: OnceLock<String> = OnceLock::new();
    URI.get_or_init(|| match crate::webapp::embedded_asset(BRAND_FAVICON) {
        Some(bytes) => format!("data:image/svg+xml;base64,{}", B64.encode(bytes)),
        None => String::new(),
    })
}

/// Brand art inside the built webapp (`app/public/` is copied to the Vite
/// output root): the wordmark for this page, and the tab icon.
const BRAND_WORDMARK: &str = "queen-wordmark.svg";
const BRAND_FAVICON: &str = "favicon.svg";

#[cfg(test)]
mod tests {
    use super::*;

    fn test_key() -> hmac::Key {
        hmac::Key::new(hmac::HMAC_SHA256, b"unit-test-state-secret")
    }

    fn uref() -> UserRef {
        UserRef {
            user_id: Uuid::new_v4(),
            tenant_id: Uuid::new_v4(),
        }
    }

    // --- signed state -------------------------------------------------------

    #[test]
    fn a_state_is_bound_to_the_browser_that_started_the_flow() {
        let mut h = HeaderMap::new();
        h.insert(
            header::COOKIE,
            HeaderValue::from_static("a=1; __Host-q_oauth=n1; b=2"),
        );
        assert!(cookie_carries("__Host-q_oauth", &h, "n1"));
        // Someone else's callback URL: a valid signed state, another nonce.
        assert!(!cookie_carries("__Host-q_oauth", &h, "n2"));
        // No cookie at all (the victim never started a flow).
        assert!(!cookie_carries("__Host-q_oauth", &HeaderMap::new(), "n1"));
        // A same-valued cookie under another name does not count.
        assert!(!cookie_carries("q_oauth", &h, "n1"));
        assert!(!cookie_carries("__Host-q_oauth", &h, ""));
    }

    #[test]
    fn state_roundtrip_ok() {
        let k = test_key();
        let tok = sign_state(&k, "nonce123", "/dashboard", STATE_TTL_S);
        let (n, x) = verify_state(&k, &tok).expect("valid state verifies");
        assert_eq!(n, "nonce123");
        assert_eq!(x, "/dashboard");
    }

    #[test]
    fn state_tamper_rejected() {
        let k = test_key();
        let tok = sign_state(&k, "nonce123", "/dashboard", STATE_TTL_S);
        // flip one char of the payload segment -> signature no longer matches
        let (p, s) = tok.split_once('.').unwrap();
        let mut pv: Vec<char> = p.chars().collect();
        pv[0] = if pv[0] == 'A' { 'B' } else { 'A' };
        let tampered = format!("{}.{}", pv.into_iter().collect::<String>(), s);
        assert!(
            verify_state(&k, &tampered).is_none(),
            "tampered payload must be rejected"
        );
        // wrong key also rejected
        let other = hmac::Key::new(hmac::HMAC_SHA256, b"a-different-secret");
        assert!(
            verify_state(&other, &tok).is_none(),
            "foreign signature must be rejected"
        );
    }

    #[test]
    fn state_expiry_rejected() {
        let k = test_key();
        let tok = sign_state(&k, "n", "/", -10); // already expired
        assert!(verify_state(&k, &tok).is_none());
    }

    #[test]
    fn state_next_sanitized_on_verify() {
        // A signed-but-unsafe next (e.g. if it ever slipped in) is neutralized
        // to "/" at verify time — defense in depth.
        let k = test_key();
        let tok = sign_state(&k, "n", "//evil.com", STATE_TTL_S);
        let (_, x) = verify_state(&k, &tok).unwrap();
        assert_eq!(x, "/");
    }

    // --- open-redirect ------------------------------------------------------

    #[test]
    fn next_open_redirect_rules() {
        assert!(is_safe("/ok"));
        assert!(is_safe("/a/b?c=d"));
        assert!(!is_safe("//evil.com"));
        assert!(!is_safe("/\\evil.com"));
        assert!(!is_safe("https://evil.com"));
        assert!(!is_safe("http://evil.com"));
        assert!(!is_safe("javascript:alert(1)"));
        assert!(!is_safe("/bad\nline"));
        assert!(!is_safe("relative"));
        // safe_next falls back to "/" for the rejected ones and None
        assert_eq!(safe_next(Some("//evil.com")), "/");
        assert_eq!(safe_next(Some("/ok")), "/ok");
        assert_eq!(safe_next(None), "/");
    }

    // --- dashboard handoff --------------------------------------------------

    /// The auth host that mints and the verify-only cell that trusts it. Real
    /// Ed25519 on both sides: the point of this path is that a host with no
    /// signer can still check a signature, and a stub would test the branch
    /// while leaving the claim untested.
    fn handoff_pair() -> (crate::auth::Keys, crate::auth::Keys) {
        crate::auth::testkit::ed_handoff_pair("queen-proxy", None)
    }

    fn establish_of(h: Handoff) -> (String, u64) {
        match h {
            Handoff::Establish {
                next, max_age_s, ..
            } => (next, max_age_s),
            Handoff::Refuse(r) => panic!("expected an establish, got Refuse({r})"),
        }
    }

    #[test]
    fn verify_only_host_establishes_a_valid_handoff_and_sets_the_cookie() {
        let (auth_host, cell) = handoff_pair();
        assert!(auth_host.can_mint(), "the auth host mints");
        assert!(
            !cell.can_mint(),
            "the cell holds a public key and no signer"
        );
        assert!(cell.can_verify(), "and it can still verify with it");

        let now = now_secs();
        let token =
            crate::auth::testkit::mint_at(&auth_host, Uuid::new_v4(), now + 3600, None).unwrap();

        let (next, max_age_s) = establish_of(decide_handoff(&cell, &token, Some("/console"), now));
        assert_eq!(next, "/console");
        // The cookie lives as long as the TOKEN, not as long as this host's
        // jwt_ttl_s: it cannot mint a replacement when the token dies.
        assert_eq!(max_age_s, 3600);

        // The cookie establish_handoff ships: the CELL-scoped name, host-only.
        let cookie = handoff_cookie("queen_session", &token, true, max_age_s);
        assert!(
            cookie.starts_with(&format!("__Host-queen_session_cell={token};")),
            "cookie is the token, under the cell name: {cookie}"
        );
        for attr in [
            "Path=/",
            "HttpOnly",
            "SameSite=Lax",
            "Max-Age=3600",
            "Secure",
        ] {
            assert!(cookie.contains(attr), "missing {attr} in {cookie}");
        }
    }

    /// ⚠ The regression this cookie's shape exists for.
    ///
    /// The handoff token names ONE cell in `aud`, and every sibling enforces
    /// its own (`auth::audience_ok`). This host used to adopt it under the
    /// FLEET cookie's name and the fleet's `Domain`, which is one jar key: the
    /// browser's `.queenmq.cloud` cookie was REPLACED by a credential only this
    /// cell accepts, and every sibling console answered 401 BadAudience until
    /// the user logged in at the portal again. Invisible on a one-cell fleet,
    /// which is why it shipped.
    ///
    /// Two properties keep it fixed, and neither is sufficient alone: no
    /// `Domain` (so the fleet cookie is untouched everywhere else), and a name
    /// of its own (so the two do not collide in the jar HERE — see
    /// `auth::cell_cookie_name_of`).
    #[test]
    fn an_established_handoff_leaves_the_fleet_cookie_alone() {
        let (auth_host, cell) = handoff_pair();
        let now = now_secs();
        let token =
            crate::auth::testkit::mint_at(&auth_host, Uuid::new_v4(), now + 3600, None).unwrap();
        let (_, max_age_s) = establish_of(decide_handoff(&cell, &token, None, now));

        let cookie = handoff_cookie("queen_session", &token, true, max_age_s);
        assert!(
            !cookie.contains("Domain="),
            "host-only, or the siblings lose their session: {cookie}"
        );
        assert!(
            !cookie.starts_with("queen_session="),
            "must not be the fleet cookie's own name: {cookie}"
        );
        // `__Host-` is only legal on exactly this attribute set, and the
        // browser drops the cookie outright if it is not met.
        assert!(cookie.contains("Secure") && cookie.contains("Path=/"));
    }

    /// The fleet cookie's shape is unchanged: `Domain` is still what the login
    /// path sets, so ordinary SSO is untouched by the handoff's cookie.
    #[test]
    fn the_login_cookie_is_still_the_fleet_wide_one() {
        let cookie = build_session_cookie("queen_session", "tok", Some(".queenmq.cloud"), true, 60);
        assert!(cookie.starts_with("queen_session=tok;"));
        assert!(cookie.contains("Domain=.queenmq.cloud"), "{cookie}");
    }

    /// A logout has to clear BOTH, or it ends the half of the session the
    /// browser shows and leaves the half this host actually reads.
    #[test]
    fn a_logout_clears_the_cell_cookie_as_well_as_the_fleet_one() {
        let cleared = clear_cookie_pair("queen_session", Some(".queenmq.cloud"), true);
        assert!(cleared[0].starts_with("queen_session=;"), "{}", cleared[0]);
        assert!(cleared[0].contains("Domain=.queenmq.cloud"));
        assert!(
            cleared[1].starts_with("__Host-queen_session_cell=;"),
            "{}",
            cleared[1]
        );
        assert!(!cleared[1].contains("Domain="), "{}", cleared[1]);
        for c in &cleared {
            assert!(c.contains("Max-Age=0"), "a clear is Max-Age=0: {c}");
        }
    }

    #[test]
    fn a_handoff_token_from_another_auth_host_is_refused() {
        // Two unrelated keypairs: a token minted by a fleet this cell does not
        // trust must not open its console, however well-formed it is.
        let (_, cell) = handoff_pair();
        let (stranger, _) = handoff_pair();
        let now = now_secs();
        let token =
            crate::auth::testkit::mint_at(&stranger, Uuid::new_v4(), now + 3600, None).unwrap();
        assert_eq!(
            decide_handoff(&cell, &token, Some("/console"), now),
            Handoff::Refuse("signature invalid")
        );
    }

    #[test]
    fn an_expired_handoff_token_is_refused() {
        let (auth_host, cell) = handoff_pair();
        let now = now_secs();
        // Well past jsonwebtoken's 60s leeway.
        let token =
            crate::auth::testkit::mint_at(&auth_host, Uuid::new_v4(), now - 3600, None).unwrap();
        assert_eq!(
            decide_handoff(&cell, &token, Some("/console"), now),
            Handoff::Refuse("expired")
        );

        // And the edge the leeway lets through: verification accepts a token
        // 30s dead, but there is no session left to hand over, so it is refused
        // here rather than set as a cookie the browser drops on arrival.
        let just_dead =
            crate::auth::testkit::mint_at(&auth_host, Uuid::new_v4(), now - 30, None).unwrap();
        assert_eq!(
            decide_handoff(&cell, &just_dead, Some("/console"), now),
            Handoff::Refuse("expired")
        );
    }

    #[test]
    fn a_handoff_minted_for_another_cell_is_refused() {
        // The `aud` binding, through the handoff path: this cell expects
        // `cell-a`, and a token stamped for `cell-b` verifies on signature and
        // issuer alone. auth.rs owns the rule; this pins that the handoff
        // inherits it instead of routing around it.
        let (auth_host, cell) =
            crate::auth::testkit::ed_handoff_pair("queen-proxy", Some("cell-a"));
        let now = now_secs();
        let ours =
            crate::auth::testkit::mint_at(&auth_host, Uuid::new_v4(), now + 3600, Some("cell-a"))
                .unwrap();
        assert_eq!(
            establish_of(decide_handoff(&cell, &ours, Some("/"), now)).0,
            "/"
        );

        let theirs =
            crate::auth::testkit::mint_at(&auth_host, Uuid::new_v4(), now + 3600, Some("cell-b"))
                .unwrap();
        assert_eq!(
            decide_handoff(&cell, &theirs, Some("/console"), now),
            Handoff::Refuse("minted for another cell")
        );
    }

    #[test]
    fn a_refused_handoff_carries_an_unsafe_next_nowhere() {
        // A refusal is a 401, never a redirect, so `next` is not even consulted
        // on that path, and an accepted one is sanitized by `safe_next`.
        let (auth_host, cell) = handoff_pair();
        let now = now_secs();
        let token =
            crate::auth::testkit::mint_at(&auth_host, Uuid::new_v4(), now + 3600, None).unwrap();
        assert_eq!(
            establish_of(decide_handoff(&cell, &token, Some("//evil.com"), now)).0,
            "/"
        );
        assert_eq!(
            establish_of(decide_handoff(&cell, &token, None, now)).0,
            "/"
        );
    }

    #[test]
    fn a_mint_capable_host_is_never_the_handoff() {
        // The whole guarantee that the auth host's endpoint is unchanged: on a
        // host that can mint, `?token=` routes nowhere new.
        assert!(!is_handoff(true, Some("a.b.c")));
        assert!(!is_handoff(true, None));
        // Verify-only, but no token: the SPA's own call, which still answers
        // the 503 it always did rather than being read as an empty handoff.
        // That 503 is a contract, not a dead end — see the test below.
        assert!(!is_handoff(false, None));
        assert!(!is_handoff(false, Some("")));
        assert!(!is_handoff(false, Some("   ")));
        assert!(is_handoff(false, Some("a.b.c")));
    }

    #[tokio::test]
    async fn the_no_signer_answer_is_the_contract_the_console_reads() {
        // Where the case above lands: a verify-only cell cannot mint, so the
        // SPA's own /auth/session-token call falls through to `err_no_signer`.
        //
        // The console reads THIS pair — 503 plus `code: "not_configured"` — to
        // decide it must run on the session cookie instead of a bearer
        // (console/src/api.js, `isNoSigner`). It is deliberately both halves:
        // a bare 503 is also what a load balancer says in front of a restarting
        // instance, and the console must keep treating that one as an error.
        //
        // Change either half without changing api.js and every fleet cell's
        // /console/ goes back to dying on load with "could not start a session
        // (HTTP 503)" — measured against a real cell on 2026-08-29.
        let resp = err_no_signer();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            resp.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/json"
        );

        let bytes = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["code"], "not_configured");
        // The prose half belongs to the operator reading it, not to the
        // console, so it may be reworded freely — but it has to be there.
        assert!(body["error"].as_str().is_some_and(|s| !s.is_empty()));
    }

    // --- resolution policy --------------------------------------------------

    #[test]
    fn resolve_existing_identity_logs_in() {
        let u = uref();
        assert_eq!(
            decide_resolution(Some(u.clone()), None, true, false),
            Resolution::Login(u)
        );
    }

    #[test]
    fn resolve_links_verified_email_match() {
        let u = uref();
        // no identity yet, but a verified email matches an existing user -> Link
        assert_eq!(
            decide_resolution(None, Some(u.clone()), true, false),
            Resolution::Link(u)
        );
    }

    #[test]
    fn resolve_unverified_email_does_not_link() {
        let u = uref();
        // email match present but NOT verified -> must not link; no autoprovision -> Deny
        assert_eq!(
            decide_resolution(None, Some(u), false, false),
            Resolution::Deny
        );
    }

    #[test]
    fn resolve_autoprovision_off_denies() {
        assert_eq!(decide_resolution(None, None, true, false), Resolution::Deny);
    }

    #[test]
    fn resolve_autoprovision_on_provisions() {
        assert_eq!(
            decide_resolution(None, None, true, true),
            Resolution::Provision
        );
    }

    // --- Google claims ------------------------------------------------------

    fn gclaims(email_verified: Value, nonce: &str) -> GoogleClaims {
        GoogleClaims {
            sub: Some("google-sub-123".to_string()),
            email: Some("User@Example.com".to_string()),
            email_verified: Some(email_verified),
            nonce: Some(nonce.to_string()),
            hd: None,
        }
    }

    /// No domain restriction — the shape every pre-existing test asserts.
    const ANY_DOMAIN: &[String] = &[];

    fn domains(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn google_verified_email_ok_and_lowercased() {
        let c = gclaims(json!(true), "n1");
        let id = validate_google_claims(&c, "n1", ANY_DOMAIN).expect("verified claims ok");
        assert_eq!(id.sub, "google-sub-123");
        assert_eq!(id.email, "user@example.com");
        // string "true" also accepted (real Google payloads vary)
        let c2 = gclaims(json!("true"), "n1");
        assert!(validate_google_claims(&c2, "n1", ANY_DOMAIN).is_ok());
    }

    #[test]
    fn google_unverified_email_rejected() {
        let c = gclaims(json!(false), "n1");
        assert_eq!(
            validate_google_claims(&c, "n1", ANY_DOMAIN),
            Err(ClaimErr::EmailUnverified)
        );
        let c2 = gclaims(json!("false"), "n1");
        assert_eq!(
            validate_google_claims(&c2, "n1", ANY_DOMAIN),
            Err(ClaimErr::EmailUnverified)
        );
    }

    #[test]
    fn google_nonce_mismatch_rejected() {
        let c = gclaims(json!(true), "n1");
        assert_eq!(
            validate_google_claims(&c, "different", ANY_DOMAIN),
            Err(ClaimErr::NonceMismatch)
        );
    }

    #[test]
    fn google_missing_email_rejected() {
        let c = GoogleClaims {
            sub: Some("s".to_string()),
            email: None,
            email_verified: Some(json!(true)),
            nonce: Some("n1".to_string()),
            hd: None,
        };
        assert_eq!(
            validate_google_claims(&c, "n1", ANY_DOMAIN),
            Err(ClaimErr::MissingEmail)
        );
    }

    // --- Google domain allowlist --------------------------------------------

    #[test]
    fn google_domain_allowed_via_hd_claim() {
        let mut c = gclaims(json!(true), "n1");
        c.hd = Some("Smartpricing.IT".to_string());
        c.email = Some("alice@smartpricing.it".to_string());
        let id = validate_google_claims(&c, "n1", &domains(&["smartpricing.it"]))
            .expect("hd matches the allowlist");
        assert_eq!(id.email, "alice@smartpricing.it");
    }

    #[test]
    fn google_domain_allowed_via_email_when_hd_absent() {
        // Workspace sets `hd`; this covers the case where it does not arrive but
        // the verified address is still at an allowed domain.
        let mut c = gclaims(json!(true), "n1");
        c.hd = None;
        c.email = Some("alice@smartpricing.it".to_string());
        assert!(validate_google_claims(&c, "n1", &domains(&["smartpricing.it"])).is_ok());
    }

    #[test]
    fn google_domain_rejected_when_neither_matches() {
        let mut c = gclaims(json!(true), "n1");
        c.hd = Some("evil.example".to_string());
        c.email = Some("attacker@evil.example".to_string());
        assert_eq!(
            validate_google_claims(&c, "n1", &domains(&["smartpricing.it"])),
            Err(ClaimErr::DomainNotAllowed)
        );
    }

    #[test]
    fn google_domain_empty_allowlist_allows_any() {
        let mut c = gclaims(json!(true), "n1");
        c.email = Some("someone@gmail.com".to_string());
        assert!(validate_google_claims(&c, "n1", ANY_DOMAIN).is_ok());
    }

    #[test]
    fn google_domain_check_runs_after_verification() {
        // An unverified email must not be reported as a domain problem: the
        // stronger rejection wins so the log says what actually happened.
        let mut c = gclaims(json!(false), "n1");
        c.email = Some("attacker@evil.example".to_string());
        assert_eq!(
            validate_google_claims(&c, "n1", &domains(&["smartpricing.it"])),
            Err(ClaimErr::EmailUnverified)
        );
    }

    #[test]
    fn google_domain_multiple_and_subdomain_is_not_a_match() {
        let mut c = gclaims(json!(true), "n1");
        c.hd = None;
        c.email = Some("u@sub.smartpricing.it".to_string());
        // Exact match only — a subdomain is a different domain.
        assert_eq!(
            validate_google_claims(&c, "n1", &domains(&["smartpricing.it", "smartness.com"])),
            Err(ClaimErr::DomainNotAllowed)
        );
        c.email = Some("u@smartness.com".to_string());
        assert!(
            validate_google_claims(&c, "n1", &domains(&["smartpricing.it", "smartness.com"]))
                .is_ok()
        );
    }

    // --- GitHub email selection --------------------------------------------

    #[test]
    fn github_unverified_primary_rejected() {
        let emails = json!([
            { "email": "primary@example.com", "primary": true, "verified": false },
            { "email": "old@example.com", "primary": false, "verified": true }
        ]);
        assert_eq!(select_github_email(&emails), None);
    }

    #[test]
    fn github_verified_primary_selected_and_lowercased() {
        let emails = json!([
            { "email": "Other@example.com", "primary": false, "verified": true },
            { "email": "Primary@Example.com", "primary": true, "verified": true }
        ]);
        assert_eq!(
            select_github_email(&emails),
            Some("primary@example.com".to_string())
        );
    }

    #[test]
    fn github_user_id_from_number_or_string() {
        assert_eq!(github_user_id(&json!({ "id": 42 })), Some("42".to_string()));
        assert_eq!(
            github_user_id(&json!({ "id": "42" })),
            Some("42".to_string())
        );
        assert_eq!(github_user_id(&json!({ "login": "x" })), None);
    }

    // --- misc ---------------------------------------------------------------

    #[test]
    fn qs_encodes_reserved() {
        let s = qs(&[
            ("scope", "openid email profile"),
            ("redirect_uri", "https://a/b?x=1"),
        ]);
        assert_eq!(
            s,
            "scope=openid%20email%20profile&redirect_uri=https%3A%2F%2Fa%2Fb%3Fx%3D1"
        );
    }

    // --- sign-in providers --------------------------------------------------

    #[test]
    fn google_is_offered_whenever_it_is_fully_configured() {
        // The regression this guards: the sign-in page used to list a provider
        // on its client id alone, while the callback also needs the secret —
        // so a half-configured instance showed a Google button that walked the
        // user out to Google and 404'd them on return.
        assert_eq!(
            provider_list(true, true, false, false),
            vec![("google", "Google")]
        );
        assert_eq!(provider_list(true, false, false, false), vec![]);
        assert_eq!(provider_list(false, true, false, false), vec![]);
    }

    #[test]
    fn github_is_offered_on_the_same_terms_and_comes_second() {
        assert_eq!(
            provider_list(false, false, true, true),
            vec![("github", "GitHub")]
        );
        assert_eq!(provider_list(false, false, true, false), vec![]);
        assert_eq!(
            provider_list(true, true, true, true),
            vec![("google", "Google"), ("github", "GitHub")]
        );
    }

    #[test]
    fn no_providers_configured_is_local_login_only() {
        // What a dev cell looks like — and it must not be mistaken for a
        // provider having gone missing.
        assert!(provider_list(false, false, false, false).is_empty());
    }

    // --- which sign-in surface the host serves -------------------------------

    /// Both providers configured, so any test that renders the `Here` panel
    /// shows the whole thing.
    const BOTH: &[(&str, &str)] = &[("google", "Google"), ("github", "GitHub")];

    fn google_test_state() -> St {
        let mut cfg = crate::config::test_config(&[]);
        cfg.google_client_id = Some("test-client".into());
        cfg.google_client_secret = Some("test-secret".into());
        cfg.jwt_hs_secret = Some("test-session-secret".into());
        cfg.public_base_url = Some("http://localhost".into());
        std::sync::Arc::new(crate::state::AppState {
            cache: crate::cache::ClusterCache::new(&cfg, crate::store::Store::None),
            limits: crate::limits::Limits::new(&cfg),
            meter: std::sync::Arc::new(crate::meter::Meter::new(&cfg)),
            registry: crate::registry::Registry::new(crate::store::Store::None),
            keys: crate::auth::Keys::from_config(&cfg),
            clients: Default::default(),
            upstream: crate::upstream::Upstream::InProcess(Router::new()),
            store: crate::store::Store::None,
            cfg,
            s3: None,
        })
    }

    async fn response_text(response: Response) -> String {
        String::from_utf8(
            axum::body::to_bytes(response.into_body(), 1_000_000)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn google_cancellation_renders_a_retry_and_preserves_only_a_bound_destination() {
        let st = google_test_state();
        for (cookie_nonce, ttl, expected_next) in [
            ("nonce", STATE_TTL_S, "/queues?range=12h"),
            ("foreign", STATE_TTL_S, "/"),
            ("nonce", -1, "/"),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(header::ACCEPT, HeaderValue::from_static("text/html"));
            headers.insert(
                header::COOKIE,
                HeaderValue::from_str(&format!("{}={cookie_nonce}", state_cookie_name(&st, false)))
                    .unwrap(),
            );
            let response = google_callback(
                State(st.clone()),
                headers,
                Query(CallbackQuery {
                    code: None,
                    state: Some(sign_state(state_key(), "nonce", "/queues?range=12h", ttl)),
                    error: Some("access_denied".into()),
                }),
            )
            .await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_eq!(
                response.headers()[header::CONTENT_TYPE],
                "text/html; charset=utf-8"
            );
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
            let body = response_text(response).await;
            assert!(body.contains(&format!(
                "href=\"/auth/google?next={}\"",
                pct(expected_next)
            )));
            if expected_next == "/" {
                assert!(body.contains("expired or belongs to another browser"));
                assert!(!body.contains("/queues?range=12h"));
            } else {
                assert!(body.contains("Google sign-in was cancelled"));
            }
        }
    }

    #[tokio::test]
    async fn google_callback_keeps_the_json_contract_for_api_clients() {
        let st = google_test_state();
        let response = google_callback(
            State(st),
            HeaderMap::new(),
            Query(CallbackQuery {
                code: None,
                state: None,
                error: None,
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        let body: Value = serde_json::from_str(&response_text(response).await).unwrap();
        assert_eq!(body["code"], "invalid_state");
    }

    #[tokio::test]
    async fn google_browser_errors_keep_the_status_and_hide_provider_diagnostics() {
        let st = google_test_state();
        for (code, status, message) in [
            (
                "domain_not_allowed",
                StatusCode::FORBIDDEN,
                "This Google account is not allowed",
            ),
            (
                "not_provisioned",
                StatusCode::FORBIDDEN,
                "does not have access to QueenMQ.",
            ),
            (
                "bad_gateway",
                StatusCode::BAD_GATEWAY,
                "try again in a moment",
            ),
        ] {
            let response = google_browser_response(
                &st,
                "/queues",
                false,
                errors::json_error(status, code, "<script>private provider detail</script>"),
            )
            .await;
            assert_eq!(response.status(), status);
            let body = response_text(response).await;
            assert!(body.contains(message));
            assert!(body.contains("role=\"alert\""));
            assert!(!body.contains("private provider detail"));
        }
    }

    #[tokio::test]
    async fn google_browser_success_keeps_the_redirect_and_session_cookie() {
        let st = google_test_state();
        let response = google_browser_response(
            &st,
            "/",
            false,
            redirect(
                StatusCode::SEE_OTHER,
                "/queues",
                Some("session=test; HttpOnly"),
            ),
        )
        .await;
        assert_eq!(response.status(), StatusCode::SEE_OTHER);
        assert_eq!(response.headers()[header::LOCATION], "/queues");
        assert_eq!(
            response.headers()[header::SET_COOKIE],
            "session=test; HttpOnly"
        );
    }

    #[test]
    fn verify_only_is_the_host_that_verifies_and_cannot_mint() {
        // The capability, not the knob: this is config::JwtMode::VerifyOnly as
        // auth::Keys ends up building it.
        assert_eq!(sign_in_surface(false, true), SignIn::Elsewhere);
        // A minting host serves the form, whichever signer it built.
        assert_eq!(sign_in_surface(true, true), SignIn::Here);
        // NO MATERIAL AT ALL KEEPS THE FORM. It is the API-key-only proxy, and
        // nothing mints its sessions anywhere, so there is no control plane to
        // point it at; its form produces the 503 that names the variables to
        // set. Losing this line would put a control-plane notice on every
        // self-hosted proxy that never configured a signer.
        assert_eq!(sign_in_surface(false, false), SignIn::Here);
    }

    #[test]
    fn verify_only_replaces_the_form_with_the_notice() {
        // The dead end this closes, measured on a Queen Cloud cell: the page
        // offered email/password on a host that cannot mint a session, so every
        // submission it invited came back 503.
        let html = login_html(SignIn::Elsewhere, BOTH, None, "/", None);
        assert!(
            !html.contains("<form"),
            "no form on a host that cannot complete one"
        );
        assert!(
            !html.contains("type=\"password\""),
            "and nothing to type a password into"
        );
        assert!(
            html.contains("This host verifies sessions but does not issue them."),
            "the notice says why in the page's own voice"
        );
        assert!(
            html.contains("control plane"),
            "and where sign-in actually happens"
        );
        // The provider buttons are the same dead end one redirect later: both
        // callbacks end in `establish_session`, which cannot mint here either.
        assert!(
            !html.contains("Continue with Google"),
            "no OAuth button that 503s on return"
        );
        assert!(
            !html.contains("class=\"sep\""),
            "and no divider left over one"
        );
    }

    #[test]
    fn the_portal_link_is_rendered_only_when_it_is_configured() {
        let with = login_html(
            SignIn::Elsewhere,
            &[],
            Some((
                "https://auth.example.test/login",
                "Continue to the control plane",
            )),
            "/",
            None,
        );
        assert!(
            with.contains("<a class=\"oauth\" href=\"https://auth.example.test/login\">"),
            "the configured URL is the link"
        );
        assert!(
            with.contains(">Continue to the control plane</a>"),
            "labelled as configured"
        );
        // Absent is a supported shape, not a broken one: the same notice, with
        // nothing to click.
        let without = login_html(SignIn::Elsewhere, &[], None, "/", None);
        assert!(
            without.contains("This host verifies sessions"),
            "still explains"
        );
        assert!(
            !without.contains("<a class=\"oauth\""),
            "with no empty link left behind"
        );
    }

    #[test]
    fn the_portal_link_carries_no_next_and_escapes_what_it_is_given() {
        // `next` names a path on THIS host; the portal is a different service.
        let html = login_html(
            SignIn::Elsewhere,
            &[],
            Some(("https://auth.example.test/login", "Sign in")),
            "/clusters/prod",
            None,
        );
        assert!(
            !html.contains("/clusters/prod"),
            "the portal link is not a return path"
        );
        // Config refuses a non-http(s) URL long before this, but the page escapes
        // anyway: this is the one surface served with no session at all.
        let nasty = login_html(
            SignIn::Elsewhere,
            &[],
            Some(("https://x.test/\"><script>alert(1)</script>", "L<b>")),
            "/",
            None,
        );
        assert!(
            !nasty.contains("<script>alert"),
            "no markup escapes the href"
        );
        assert!(!nasty.contains("L<b>"), "nor the label");
    }

    #[test]
    fn a_minting_host_renders_the_form_exactly_as_before() {
        let html = login_html(
            SignIn::Here,
            BOTH,
            None,
            "/clusters/prod",
            Some("Invalid email or password."),
        );
        assert!(html.contains("<form method=\"post\" action=\"/auth/login\">"));
        assert!(html.contains("autocomplete=\"current-password\""));
        assert!(
            html.contains("value=\"/clusters/prod\""),
            "next rides the form"
        );
        assert!(html.contains("Continue with Google") && html.contains("Continue with GitHub"));
        assert!(
            html.contains("Invalid email or password."),
            "and a failed post still says so"
        );
        assert!(
            html.contains("<title>Sign in · QueenMQ</title>")
                && html.contains("<h1>Welcome to QueenMQ</h1>"),
            "the tab and the heading name QueenMQ, as the logo does"
        );
        // A portal URL set on a minting host is inert: it has a form that works.
        let with_portal = login_html(
            SignIn::Here,
            &[],
            Some(("https://auth.example.test", "Portal")),
            "/",
            None,
        );
        assert!(
            with_portal.contains("<form"),
            "the form is what this host offers"
        );
        assert!(
            !with_portal.contains("https://auth.example.test"),
            "the portal is not offered"
        );
    }

    #[test]
    fn the_notice_is_not_dressed_as_an_error() {
        // A verify-only cell is a deliberate deployment shape, not a fault. The
        // error styling (the rose `.err` block) belongs to a failed login, and
        // wearing it here would read as "something is broken" on every cloud
        // cell's sign-in page.
        let html = login_html(SignIn::Elsewhere, &[], None, "/", None);
        assert!(
            !html.contains("class=\"err\""),
            "the notice is routine, not an alarm"
        );
        assert!(html.contains("class=\"note\""));
    }

    // --- sign-in page brand -------------------------------------------------

    #[test]
    fn the_login_brand_is_embedded() {
        // The sign-in page can only inline what the build actually embedded.
        // If `app/public/queen-wordmark.svg` is renamed or the webapp is not
        // built, fail HERE rather than shipping a login page with no logo.
        let wordmark = wordmark_svg();
        assert!(
            wordmark.starts_with("<svg"),
            "the wordmark is SVG markup, with no prolog for the page to print"
        );
        assert!(wordmark.ends_with("</svg>"), "and nothing after it either");
        // One file for every look: its box and letters take the page's text
        // colour, and the stem shows the page's own ground through the box.
        assert!(
            wordmark.contains("fill=\"currentColor\""),
            "the letters follow the scheme"
        );
        assert!(
            wordmark.contains("var(--bg,") && SIGN_IN_CSS.contains(":root{--bg:"),
            "the stem is filled with a colour this page declares"
        );
        assert!(
            SIGN_IN_CSS.contains("html,body{background:var(--side)}")
                && SIGN_IN_CSS.contains(".brand{--bg:var(--side);"),
            "and where the logo stands, that colour is the ground"
        );
        assert!(
            !wordmark.contains("<script"),
            "markup that goes into the page as it is carries no code"
        );

        let favicon = favicon_data_uri()
            .strip_prefix("data:image/svg+xml;base64,")
            .expect("the favicon is an SVG data URI");
        let favicon = String::from_utf8(B64.decode(favicon).expect("valid base64")).unwrap();
        assert!(
            favicon.contains("<svg"),
            "the favicon decodes back to an SVG"
        );

        for (art, what) in [(wordmark, "wordmark"), (favicon.as_str(), "favicon")] {
            // Inlining is pointless if the art then reaches for a URL of its own:
            // webapp.rs would answer that with a 302 back to this page. It must
            // be self-contained geometry, with nothing to fetch.
            assert!(
                !art.contains("href=\"/"),
                "no same-origin refs inside the {what}"
            );
            assert!(
                !art.contains("href=\"http"),
                "no remote refs inside the {what}"
            );
            assert!(
                !art.contains("<image"),
                "the {what} is vector, with no raster to fetch"
            );
        }
    }

    // --- sign-in page look ----------------------------------------------------

    /// The custom properties one block of a stylesheet declares, with the
    /// spaces taken out of their values so the two spellings compare. Comments
    /// go first: the dashboard's are full of dashes, colons and semicolons.
    fn tokens(css: &str, block: &str) -> std::collections::BTreeMap<String, String> {
        let mut plain = String::new();
        let mut rest = css;
        while let Some(at) = rest.find("/*") {
            plain.push_str(&rest[..at]);
            rest = rest[at..].split_once("*/").map_or("", |(_, after)| after);
        }
        plain.push_str(rest);
        let from = plain
            .find(block)
            .unwrap_or_else(|| panic!("no `{block}` block"))
            + block.len();
        let body = &plain[from..from + plain[from..].find('}').expect("the block closes")];
        body.split(';')
            .filter_map(|declaration| declaration.trim().split_once(':'))
            .filter(|(name, _)| name.starts_with("--"))
            .map(|(name, value)| (name.trim().to_string(), value.replace(' ', "")))
            .collect()
    }

    #[test]
    fn the_sign_in_tokens_are_the_consoles() {
        // The page restates the console's tokens because it cannot import its
        // stylesheet, and a copy nothing checks goes stale: this page kept the
        // old design's warm greys and yellow button for weeks after the console
        // replaced that design. Every token the page declares must carry the
        // value app/src/styles/tokens.css gives it, in every theme.
        let console = include_str!("../../app/src/styles/tokens.css");
        let blocks = [
            (":root{", ":root {", 12),
            (
                ":root[data-theme='soft']{",
                ":root[data-theme='soft'] {",
                10,
            ),
            (
                ":root[data-theme='light']{",
                ":root[data-theme='light'] {",
                10,
            ),
        ];
        for (page_block, console_block, at_least) in blocks {
            let (page, console) = (
                tokens(SIGN_IN_CSS, page_block),
                tokens(console, console_block),
            );
            assert!(
                page.len() >= at_least,
                "`{page_block}` declares the page's tokens"
            );
            for (name, value) in &page {
                assert_eq!(
                    Some(value),
                    console.get(name),
                    "{name} in `{page_block}` is the console's"
                );
            }
        }
        // A colour the dark block sets and a theme forgets would show the
        // dark value in that theme: soft and light restate every one.
        let colours = |block| {
            tokens(SIGN_IN_CSS, block)
                .into_keys()
                .filter(|name| name != "--inner" && name != "--text")
                .collect::<Vec<_>>()
        };
        for theme in [":root[data-theme='soft']{", ":root[data-theme='light']{"] {
            assert_eq!(
                colours(theme),
                colours(":root{"),
                "`{theme}` sets every colour"
            );
        }
        // A name nothing declares draws nothing at all, with no error anywhere.
        let declared = tokens(SIGN_IN_CSS, ":root{");
        for used in SIGN_IN_CSS.split("var(").skip(1) {
            let name = &used[..used.find([')', ',']).expect("var() closes")];
            assert!(
                declared.contains_key(name),
                "{name} is used and not declared"
            );
        }
    }

    #[test]
    fn the_sign_in_page_takes_the_consoles_look() {
        // Same keys, same themes, the same first-visit theme and the same
        // address bars as app/src/console/useLook.js: a different key here
        // would be a page that ignores the console's theme menu.
        let look = include_str!("../../app/src/console/useLook.js");
        for (console_part, page_part) in [
            (
                "const KEY = 'queen-console-look'",
                "localStorage.getItem('queen-console-look')",
            ),
            (
                "const THEMES = ['dark', 'soft', 'light', 'system']",
                "t!=='dark'&&t!=='soft'&&t!=='light'&&t!=='system'",
            ),
            (
                "(before === 'light' ? 'light' : 'soft')",
                "t='soft';try{if(localStorage.getItem('queen-theme')==='light')t='light'}",
            ),
            (
                "pick === 'system' ? (systemLight ? 'light' : 'dark') : pick",
                "if(t==='system'){t='dark';try{if(window.matchMedia(",
            ),
            (
                "(prefers-color-scheme: light)",
                "(prefers-color-scheme: light)').matches)t='light'",
            ),
            ("root.dataset.theme = t", "r.dataset.theme=t"),
            (
                "root.style.colorScheme = t === 'light' ? 'light' : 'dark'",
                "r.style.colorScheme=t==='light'?'light':'dark'",
            ),
            (
                "const BAR = { dark: '#1f1f1f', soft: '#2b2b2b', light: '#ececec' }",
                "{dark:'#1f1f1f',soft:'#2b2b2b',light:'#ececec'}[t]",
            ),
        ] {
            assert!(
                look.contains(console_part),
                "the console resolves its look with {console_part}"
            );
            assert!(
                SIGN_IN_THEME.contains(page_part),
                "and this page with {page_part}"
            );
        }
        // The bar is the ground's own tone, in each theme.
        for (block, bar) in [
            (":root{", "#1f1f1f"),
            (":root[data-theme='soft']{", "#2b2b2b"),
            (":root[data-theme='light']{", "#ececec"),
        ] {
            assert_eq!(
                tokens(SIGN_IN_CSS, block).get("--side").map(String::as_str),
                Some(bar),
                "the address bar of `{block}` is its ground"
            );
        }
        let html = login_html(SignIn::Here, &[], None, "/", None);
        assert!(
            html.contains("<html lang=\"en\" data-theme=\"soft\">")
                && html.contains("<meta name=\"theme-color\" content=\"#2b2b2b\">"),
            "without JavaScript the page has the console's first-visit theme"
        );
        assert!(
            html.find("name=\"theme-color\"").unwrap() < html.find("<script>").unwrap(),
            "the script finds the address bar's colour already on the page"
        );
        assert!(html.contains(SIGN_IN_THEME), "the script is on the page");
        assert!(
            html.find("<script>").unwrap() < html.find("<style>").unwrap(),
            "and runs before anything is painted"
        );
    }
}
