// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Copyright (c) 2026 ZOO98
// REST + WebSocket HTTP API + Static PWA hosting for Diehao Cloud Server.

use crate::browser_hub::{BrowserBridgeHub, BrowserCommandRequest};
use crate::crypto::{
  constant_time_eq, generate_totp_secret_base32, hash_password, verify_password, verify_totp_code,
};
use crate::db::{now_ms, Database, GroupMemberRef};
use crate::ntfy::NtfyClient;
use crate::orchestrator::Orchestrator;
use crate::protocol_client::DirectUploadAttachment;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::broadcast;
use tower_http::cors::{Any, CorsLayer};
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::services::{ServeDir, ServeFile};

#[derive(Clone)]
pub struct AppState {
  pub db: Database,
  pub ntfy: NtfyClient,
  pub orch: Arc<Orchestrator>,
  pub browser_hub: BrowserBridgeHub,
  pub events_tx: broadcast::Sender<String>,
  pub setup_token: Option<String>,
  pub public_url: String,
  pub login_attempts: Arc<Mutex<HashMap<String, Vec<Instant>>>>,
}

impl AppState {
  fn check_rate_limit(&self, key: &str) -> bool {
    let mut map = self.login_attempts.lock().unwrap();
    let now = Instant::now();
    let window = Duration::from_secs(60);
    let entry = map.entry(key.to_string()).or_default();
    entry.retain(|t| now.duration_since(*t) < window);
    if entry.len() >= 8 {
      return false;
    }
    entry.push(now);
    true
  }
}

type ApiErr = (StatusCode, Json<Value>);

fn err(code: StatusCode, msg: impl Into<String>) -> ApiErr {
  (code, Json(json!({ "error": msg.into() })))
}

fn extract_bearer(headers: &HeaderMap) -> Option<String> {
  headers
    .get(axum::http::header::AUTHORIZATION)
    .and_then(|v| v.to_str().ok())
    .and_then(|s| s.strip_prefix("Bearer ").or_else(|| s.strip_prefix("bearer ")))
    .map(|s| s.trim().to_string())
    .filter(|s| !s.is_empty())
}

fn require_auth(state: &AppState, headers: &HeaderMap) -> Result<(String, String), ApiErr> {
  let Some(tok) = extract_bearer(headers) else {
    return Err(err(StatusCode::UNAUTHORIZED, "请先登录"));
  };
  match state.db.verify_device_token(&tok) {
    Ok(Some(pair)) => Ok(pair),
    Ok(None) => Err(err(StatusCode::UNAUTHORIZED, "登录态已失效，请重新登录")),
    Err(e) => Err(err(StatusCode::INTERNAL_SERVER_ERROR, e)),
  }
}

pub fn build_router(state: Arc<AppState>, static_dir: Option<PathBuf>) -> Router {
  let api = Router::new()
    .route("/health", get(health_handler))
    .route("/api/v1/auth/status", get(auth_status))
    .route("/api/v1/auth/setup", post(auth_setup))
    .route("/api/v1/auth/login", post(auth_login))
    .route("/api/v1/auth/logout", post(auth_logout))
    .route("/api/v1/auth/devices", get(auth_list_devices))
    .route("/api/v1/auth/devices/:id", delete(auth_revoke_device))
    .route("/api/v1/auth/totp/setup", post(auth_totp_setup))
    .route("/api/v1/auth/totp/enable", post(auth_totp_enable))
    // Proxies
    .route("/api/v1/proxies", get(list_proxies).post(upsert_proxy))
    .route("/api/v1/proxies/:id", delete(delete_proxy))
    .route("/api/v1/proxies/:id/test", post(test_proxy))
    // Muse Accounts & Protocol <-> WebView Handoff
    .route("/api/v1/accounts", get(list_accounts).post(create_account))
    .route("/api/v1/accounts/:id", put(update_account).delete(delete_account))
    .route("/api/v1/accounts/:id/check", post(check_account))
    .route("/api/v1/accounts/:id/web-handoff", post(issue_web_handoff))
    .route("/api/v1/web-handoff/redeem", post(redeem_web_handoff))
    .route("/api/v1/accounts/:id/cookie-sync", post(sync_account_cookie))
    // Direct Threads & Messages + Approvals
    .route("/api/v1/accounts/:id/threads", get(list_threads).post(create_thread))
    .route("/api/v1/threads/:tid/messages", get(list_direct_messages).post(send_direct_message))
    .route("/api/v1/direct-messages/:mid/approve", post(resolve_direct_approval))
    // Self-Owned Assistants (DSH / Antigravity / Butler / OpenAI-HTTP)
    .route("/api/v1/assistants", get(list_assistants).post(upsert_assistant))
    .route("/api/v1/assistants/:id", delete(delete_assistant))
    // Multi-Agent Groups
    .route("/api/v1/groups", get(list_groups).post(upsert_group))
    .route("/api/v1/groups/:id", delete(delete_group))
    .route("/api/v1/groups/:id/messages", get(list_group_messages).post(send_group_message))
    // AI-Native Shared Notes (FTS5 + Revisions + Section Patch + Rollback)
    .route("/api/v1/notes", get(list_notes).post(upsert_note))
    .route("/api/v1/notes/:id", put(update_note).delete(delete_note))
    .route("/api/v1/notes/:id/patch-section", post(patch_note_section))
    .route("/api/v1/notes/:id/revisions", get(list_note_revisions))
    .route("/api/v1/notes/:id/rollback", post(rollback_note))
    // Remote Chrome Browser Bridge
    .route("/api/v1/browser-bridge/status", get(browser_bridge_status))
    .route("/api/v1/browser-bridge/rotate-token", post(browser_bridge_rotate_token))
    .route("/api/v1/browser-bridge/command", post(browser_bridge_command))
    .route("/ws/browser-bridge", get(ws_browser_bridge))
    // Push & Realtime WS
    .route("/api/v1/push/test", post(push_test))
    .route("/api/v1/ws", get(ws_events))
    .with_state(state);

  let cors = CorsLayer::new()
    .allow_origin(Any)
    .allow_methods(Any)
    .allow_headers(Any);

  let mut router = api
    .layer(RequestBodyLimitLayer::new(32 * 1024 * 1024))
    .layer(cors);

  if let Some(dir) = static_dir {
    if dir.exists() {
      let index = dir.join("index.html");
      let svc = ServeDir::new(dir).fallback(ServeFile::new(index));
      router = router.fallback_service(svc);
    }
  }
  router
}

async fn health_handler(State(st): State<Arc<AppState>>) -> Json<Value> {
  let initialized = st.db.has_any_user().unwrap_or(false);
  let clients = st.browser_hub.list_clients().await.len();
  Json(json!({
    "ok": true,
    "service": "diehao-cloud-server",
    "version": env!("CARGO_PKG_VERSION"),
    "initialized": initialized,
    "ntfyConfigured": st.ntfy.is_configured(),
    "connectedBrowsers": clients,
    "ts": now_ms(),
  }))
}

async fn auth_status(State(st): State<Arc<AppState>>, headers: HeaderMap) -> Json<Value> {
  let initialized = st.db.has_any_user().unwrap_or(false);
  let authed = require_auth(&st, &headers).is_ok();
  Json(json!({
    "initialized": initialized,
    "authenticated": authed,
    "requiresSetupToken": st.setup_token.is_some(),
    "ntfyConfigured": st.ntfy.is_configured(),
    "ntfyTopic": st.ntfy.topic_preview(),
    "publicUrl": st.public_url,
    "version": env!("CARGO_PKG_VERSION"),
  }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SetupReq {
  username: String,
  password: String,
  #[serde(default)]
  setup_token: Option<String>,
  #[serde(default)]
  device_name: Option<String>,
  #[serde(default)]
  platform: Option<String>,
}

async fn auth_setup(
  State(st): State<Arc<AppState>>,
  Json(req): Json<SetupReq>,
) -> Result<Json<Value>, ApiErr> {
  if !st.check_rate_limit("setup") {
    return Err(err(StatusCode::TOO_MANY_REQUESTS, "请求过于频繁，请 1 分钟后重试"));
  }
  if let Some(ref expected) = st.setup_token {
    let supplied = req.setup_token.as_deref().unwrap_or("").trim();
    if !constant_time_eq(supplied.as_bytes(), expected.as_bytes()) {
      return Err(err(StatusCode::FORBIDDEN, "初始化口令（Setup Token）不正确"));
    }
  }
  if req.username.trim().len() < 2 || req.password.len() < 8 {
    return Err(err(
      StatusCode::BAD_REQUEST,
      "用户名至少 2 个字符，密码至少 8 位",
    ));
  }
  let ph = hash_password(&req.password);
  let user = st
    .db
    .create_owner_user(&req.username, &ph)
    .map_err(|e| err(StatusCode::CONFLICT, e))?;
  let (device, token) = st
    .db
    .create_device_session(
      &user.id,
      req.device_name.as_deref().unwrap_or("Primary Web"),
      req.platform.as_deref().unwrap_or("web"),
    )
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({
    "user": user,
    "device": device,
    "token": token,
  })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LoginReq {
  username: String,
  password: String,
  #[serde(default)]
  totp_code: Option<String>,
  #[serde(default)]
  device_name: Option<String>,
  #[serde(default)]
  platform: Option<String>,
}

async fn auth_login(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Json(req): Json<LoginReq>,
) -> Result<Json<Value>, ApiErr> {
  let ip_key = headers
    .get("x-real-ip")
    .and_then(|v| v.to_str().ok())
    .unwrap_or("direct");
  if !st.check_rate_limit(ip_key) {
    return Err(err(StatusCode::TOO_MANY_REQUESTS, "登录尝试过多，请稍后再试"));
  }
  let Some((user, ph, totp_secret)) = st
    .db
    .find_user_for_login(&req.username)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?
  else {
    return Err(err(StatusCode::UNAUTHORIZED, "用户名或密码错误"));
  };
  if !verify_password(&req.password, &ph) {
    return Err(err(StatusCode::UNAUTHORIZED, "用户名或密码错误"));
  }
  if user.totp_enabled {
    let Some(secret) = totp_secret else {
      return Err(err(StatusCode::INTERNAL_SERVER_ERROR, "2FA 配置异常"));
    };
    let code = req.totp_code.as_deref().unwrap_or("");
    if code.trim().is_empty() {
      return Err(err(StatusCode::PRECONDITION_REQUIRED, "NEED_TOTP"));
    }
    if !verify_totp_code(&secret, code) {
      return Err(err(StatusCode::UNAUTHORIZED, "动态验证码（2FA）错误"));
    }
  }
  let (device, token) = st
    .db
    .create_device_session(
      &user.id,
      req.device_name.as_deref().unwrap_or("Web Device"),
      req.platform.as_deref().unwrap_or("web"),
    )
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({
    "user": user,
    "device": device,
    "token": token,
  })))
}

async fn auth_logout(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
) -> Result<Json<Value>, ApiErr> {
  let (dev_id, _) = require_auth(&st, &headers)?;
  st.db
    .revoke_device(&dev_id)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({ "ok": true })))
}

async fn auth_list_devices(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
) -> Result<Json<Value>, ApiErr> {
  let (dev_id, _) = require_auth(&st, &headers)?;
  let list = st
    .db
    .list_devices(&dev_id)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({ "devices": list })))
}

async fn auth_revoke_device(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(id): Path<String>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  st.db
    .revoke_device(&id)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({ "ok": true })))
}

async fn auth_totp_setup(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
) -> Result<Json<Value>, ApiErr> {
  let (_, user_id) = require_auth(&st, &headers)?;
  let secret = generate_totp_secret_base32();
  st.db
    .set_totp_secret(&user_id, &secret, false)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  let otpauth = format!("otpauth://totp/DiehaoCloud:owner?secret={secret}&issuer=DiehaoCloud");
  Ok(Json(json!({ "secret": secret, "otpauthUrl": otpauth })))
}

#[derive(Deserialize)]
struct TotpEnableReq {
  code: String,
}

async fn auth_totp_enable(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Json(req): Json<TotpEnableReq>,
) -> Result<Json<Value>, ApiErr> {
  let (_, user_id) = require_auth(&st, &headers)?;
  let Some((secret, _)) = st
    .db
    .get_totp_secret(&user_id)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?
  else {
    return Err(err(StatusCode::BAD_REQUEST, "请先生成 2FA 密钥"));
  };
  if !verify_totp_code(&secret, &req.code) {
    return Err(err(StatusCode::BAD_REQUEST, "动态验证码不正确，请核对后重试"));
  }
  st.db
    .set_totp_secret(&user_id, &secret, true)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({ "ok": true, "totpEnabled": true })))
}

// ---------------- Proxies ----------------

async fn list_proxies(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let proxies = st
    .db
    .list_proxies()
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({ "proxies": proxies })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpsertProxyReq {
  #[serde(default)]
  id: Option<String>,
  name: String,
  proxy_url: String,
  #[serde(default)]
  region: String,
}

async fn upsert_proxy(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Json(req): Json<UpsertProxyReq>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let proxy = st
    .db
    .upsert_proxy(req.id, &req.name, &req.proxy_url, &req.region)
    .map_err(|e| err(StatusCode::BAD_REQUEST, e))?;
  Ok(Json(json!({ "proxy": proxy })))
}

async fn delete_proxy(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(id): Path<String>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  st.db
    .delete_proxy(&id)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({ "ok": true })))
}

async fn test_proxy(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(id): Path<String>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let Some(raw) = st
    .db
    .get_proxy_url(&id)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?
  else {
    return Err(err(StatusCode::NOT_FOUND, "代理节点不存在"));
  };
  let started = Instant::now();
  let mut builder = crate::platform::new_reqwest_client_builder().timeout(Duration::from_secs(10));
  if let Ok(p) = reqwest::Proxy::all(&raw) {
    builder = builder.no_proxy().proxy(p);
  }
  let client = builder
    .build()
    .map_err(|e| err(StatusCode::BAD_REQUEST, format!("代理构建失败: {e}")))?;
  match client.get("https://api.ipify.org?format=json").send().await {
    Ok(resp) if resp.status().is_success() => {
      let ms = started.elapsed().as_millis() as u64;
      let ip = resp
        .json::<Value>()
        .await
        .ok()
        .and_then(|v| v.get("ip").and_then(|x| x.as_str()).map(ToString::to_string));
      let _ = st.db.update_proxy_probe(&id, "ok", Some(ms), ip.as_deref());
      Ok(Json(json!({ "ok": true, "latencyMs": ms, "exitIp": ip })))
    }
    Ok(resp) => {
      let _ = st.db.update_proxy_probe(&id, "error", None, None);
      Err(err(StatusCode::BAD_GATEWAY, format!("测速返回 HTTP {}", resp.status())))
    }
    Err(e) => {
      let _ = st.db.update_proxy_probe(&id, "error", None, None);
      Err(err(StatusCode::BAD_GATEWAY, format!("测速失败: {e}")))
    }
  }
}

// ---------------- Muse Accounts & Handoff ----------------

async fn list_accounts(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let accounts = st
    .db
    .list_accounts()
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({ "accounts": accounts })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateAccountReq {
  alias: String,
  #[serde(default)]
  cookie: String,
  #[serde(default)]
  proxy_id: Option<String>,
  #[serde(default)]
  auto_approve: bool,
}

async fn create_account(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Json(req): Json<CreateAccountReq>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  if req.alias.trim().is_empty() {
    return Err(err(StatusCode::BAD_REQUEST, "请填写账号别名"));
  }
  let acc = st
    .db
    .create_account(&req.alias, &req.cookie, req.proxy_id, req.auto_approve)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  if acc.has_cookie {
    let orch = Arc::clone(&st.orch);
    let aid = acc.id.clone();
    tokio::spawn(async move {
      let _ = orch.check_account_health(&aid, true).await;
    });
  }
  Ok(Json(json!({ "account": acc })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpdateAccountReq {
  #[serde(default)]
  alias: Option<String>,
  #[serde(default)]
  cookie: Option<String>,
  #[serde(default)]
  proxy_id: Option<Option<String>>,
  #[serde(default)]
  mode: Option<String>,
  #[serde(default)]
  auto_approve: Option<bool>,
}

async fn update_account(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(id): Path<String>,
  Json(req): Json<UpdateAccountReq>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let proxy_ref = req.proxy_id.as_ref().map(|inner| inner.as_deref());
  let acc = st
    .db
    .update_account(
      &id,
      req.alias.as_deref(),
      req.cookie.as_deref(),
      proxy_ref,
      req.mode.as_deref(),
      req.auto_approve,
    )
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  if req.cookie.is_some() {
    crate::protocol_muse::invalidate_account_caches(&id);
  }
  Ok(Json(json!({ "account": acc })))
}

async fn delete_account(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(id): Path<String>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  st.db
    .delete_account(&id)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  crate::protocol_muse::invalidate_account_caches(&id);
  Ok(Json(json!({ "ok": true })))
}

async fn check_account(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(id): Path<String>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  st.orch
    .check_account_health(&id, false)
    .await
    .map_err(|e| err(StatusCode::BAD_GATEWAY, e))?;
  let acc = st
    .db
    .list_accounts()
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?
    .into_iter()
    .find(|a| a.id == id);
  Ok(Json(json!({ "account": acc })))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct HandoffReq {
  #[serde(default)]
  thread_id: Option<String>,
}

async fn issue_web_handoff(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(id): Path<String>,
  body: Option<Json<HandoffReq>>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let tid = body.and_then(|b| b.0.thread_id);
  let muse_url = if let Some(ref t) = tid {
    st.db
      .get_thread(t)
      .ok()
      .flatten()
      .map(|th| th.muse_url)
      .unwrap_or_else(|| "https://muse.ai/".to_string())
  } else {
    "https://muse.ai/".to_string()
  };
  let payload = st
    .db
    .issue_handoff_ticket(&id, &muse_url)
    .map_err(|e| err(StatusCode::BAD_REQUEST, e))?;
  Ok(Json(json!({ "handoff": payload })))
}

#[derive(Deserialize)]
struct RedeemHandoffReq {
  ticket: String,
}

async fn redeem_web_handoff(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Json(req): Json<RedeemHandoffReq>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let data = st
    .db
    .redeem_handoff_ticket(&req.ticket)
    .map_err(|e| err(StatusCode::BAD_REQUEST, e))?;
  Ok(Json(json!({ "handoff": data })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CookieSyncReq {
  cookie: String,
}

async fn sync_account_cookie(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(id): Path<String>,
  Json(req): Json<CookieSyncReq>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let acc = st
    .db
    .update_account(&id, None, Some(&req.cookie), None, None, None)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  crate::protocol_muse::invalidate_account_caches(&id);
  let orch = Arc::clone(&st.orch);
  let aid = id.clone();
  tokio::spawn(async move {
    let _ = orch.check_account_health(&aid, true).await;
  });
  Ok(Json(json!({ "account": acc })))
}

// ---------------- Threads & Direct Chat ----------------

async fn list_threads(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(id): Path<String>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let threads = st
    .db
    .list_threads(&id)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({ "threads": threads })))
}

#[derive(Deserialize)]
struct CreateThreadReq {
  title: String,
}

async fn create_thread(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(id): Path<String>,
  Json(req): Json<CreateThreadReq>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let title = if req.title.trim().is_empty() {
    "新独立会话"
  } else {
    req.title.trim()
  };
  let thread = st
    .db
    .create_thread(&id, title)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({ "thread": thread })))
}

async fn list_direct_messages(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(tid): Path<String>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let messages = st
    .db
    .list_direct_messages(&tid, 200)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({ "messages": messages })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SendDirectReq {
  content: String,
  #[serde(default = "default_true")]
  include_notes: bool,
  #[serde(default)]
  attachments: Vec<DirectUploadAttachment>,
}

fn default_true() -> bool {
  true
}

async fn send_direct_message(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(tid): Path<String>,
  Json(req): Json<SendDirectReq>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  if req.content.trim().is_empty() && req.attachments.is_empty() {
    return Err(err(StatusCode::BAD_REQUEST, "消息内容不能为空"));
  }
  let thread = st
    .db
    .get_thread(&tid)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?
    .ok_or_else(|| err(StatusCode::NOT_FOUND, "会话线程不存在"))?;
  let (user_msg, assistant_msg) = Arc::clone(&st.orch)
    .send_direct_message(
      thread.account_id,
      tid,
      req.content,
      req.include_notes,
      req.attachments,
    )
    .await
    .map_err(|e| err(StatusCode::BAD_REQUEST, e))?;
  Ok(Json(json!({ "userMessage": user_msg, "assistantMessage": assistant_msg })))
}

#[derive(Deserialize)]
struct ApproveReq {
  decision: String,
}

async fn resolve_direct_approval(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(mid): Path<String>,
  Json(req): Json<ApproveReq>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let updated = Arc::clone(&st.orch)
    .resolve_direct_approval(mid, req.decision)
    .await
    .map_err(|e| err(StatusCode::BAD_REQUEST, e))?;
  Ok(Json(json!({ "message": updated })))
}

// ---------------- Self-Owned Assistants ----------------

async fn list_assistants(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let list = st
    .db
    .list_assistants()
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({ "assistants": list })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpsertAssistantReq {
  #[serde(default)]
  id: Option<String>,
  name: String,
  #[serde(default = "default_ast_kind")]
  kind: String,
  endpoint_url: String,
  #[serde(default)]
  api_key: Option<String>,
  #[serde(default)]
  model: String,
  #[serde(default)]
  system_prompt: String,
  #[serde(default = "default_true")]
  enabled: bool,
}

fn default_ast_kind() -> String {
  "openai_http".to_string()
}

async fn upsert_assistant(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Json(req): Json<UpsertAssistantReq>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let ast = st
    .db
    .upsert_assistant(
      req.id,
      &req.name,
      &req.kind,
      &req.endpoint_url,
      req.api_key.as_deref(),
      &req.model,
      &req.system_prompt,
      req.enabled,
    )
    .map_err(|e| err(StatusCode::BAD_REQUEST, e))?;
  Ok(Json(json!({ "assistant": ast })))
}

async fn delete_assistant(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(id): Path<String>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  st.db
    .delete_assistant(&id)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({ "ok": true })))
}

// ---------------- Groups ----------------

async fn list_groups(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let groups = st
    .db
    .list_groups()
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({ "groups": groups })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpsertGroupReq {
  #[serde(default)]
  id: Option<String>,
  name: String,
  #[serde(default)]
  mode: String,
  #[serde(default)]
  members: Vec<GroupMemberRef>,
  #[serde(default)]
  system_prompt: String,
}

async fn upsert_group(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Json(req): Json<UpsertGroupReq>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let group = st
    .db
    .upsert_group(req.id, &req.name, &req.mode, &req.members, &req.system_prompt)
    .map_err(|e| err(StatusCode::BAD_REQUEST, e))?;
  Ok(Json(json!({ "group": group })))
}

async fn delete_group(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(id): Path<String>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  st.db
    .delete_group(&id)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({ "ok": true })))
}

async fn list_group_messages(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(id): Path<String>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let messages = st
    .db
    .list_group_messages(&id, 200)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({ "messages": messages })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SendGroupReq {
  content: String,
  #[serde(default)]
  targets: Vec<String>,
}

async fn send_group_message(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(id): Path<String>,
  Json(req): Json<SendGroupReq>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let group = st
    .db
    .list_groups()
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?
    .into_iter()
    .find(|g| g.id == id)
    .ok_or_else(|| err(StatusCode::NOT_FOUND, "群聊不存在"))?;
  let (user_msg, replies) = Arc::clone(&st.orch)
    .send_group_message(group, req.content, req.targets)
    .await
    .map_err(|e| err(StatusCode::BAD_REQUEST, e))?;
  Ok(Json(json!({ "userMessage": user_msg, "replies": replies })))
}

// ---------------- AI-Native Shared Notes ----------------

#[derive(Deserialize)]
struct NoteSearchQuery {
  #[serde(default)]
  q: Option<String>,
}

async fn list_notes(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Query(query): Query<NoteSearchQuery>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let notes = st
    .db
    .list_notes(query.q.as_deref())
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({ "notes": notes })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpsertNoteReq {
  #[serde(default)]
  id: Option<String>,
  title: String,
  #[serde(default)]
  content: String,
  #[serde(default)]
  tags: Vec<String>,
  #[serde(default)]
  pinned: Option<bool>,
  #[serde(default)]
  expected_version: Option<u64>,
  #[serde(default)]
  source_label: Option<String>,
}

async fn upsert_note(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Json(req): Json<UpsertNoteReq>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let editor = req.source_label.as_deref().unwrap_or("我");
  let note = st
    .db
    .upsert_note(
      req.id,
      &req.title,
      &req.content,
      &req.tags,
      req.pinned,
      req.source_label.as_deref(),
      req.expected_version,
      editor,
      "手动保存",
    )
    .map_err(|e| err(StatusCode::CONFLICT, e))?;
  st.orch.emit("note_updated", json!(note));
  Ok(Json(json!({ "note": note })))
}

async fn update_note(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(id): Path<String>,
  Json(mut req): Json<UpsertNoteReq>,
) -> Result<Json<Value>, ApiErr> {
  req.id = Some(id);
  upsert_note(State(st), headers, Json(req)).await
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PatchSectionReq {
  heading: String,
  body: String,
  #[serde(default)]
  editor: Option<String>,
}

async fn patch_note_section(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(id): Path<String>,
  Json(req): Json<PatchSectionReq>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let editor = req.editor.as_deref().unwrap_or("助手");
  let note = st
    .db
    .patch_note_section(&id, &req.heading, &req.body, editor)
    .map_err(|e| err(StatusCode::BAD_REQUEST, e))?;
  st.orch.emit("note_updated", json!(note));
  Ok(Json(json!({ "note": note })))
}

async fn list_note_revisions(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(id): Path<String>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let revisions = st
    .db
    .list_note_revisions(&id)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({ "revisions": revisions })))
}

#[derive(Deserialize)]
struct RollbackReq {
  version: u64,
}

async fn rollback_note(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(id): Path<String>,
  Json(req): Json<RollbackReq>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let note = st
    .db
    .rollback_note(&id, req.version, "我")
    .map_err(|e| err(StatusCode::BAD_REQUEST, e))?;
  st.orch.emit("note_updated", json!(note));
  Ok(Json(json!({ "note": note })))
}

async fn delete_note(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Path(id): Path<String>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  st.db
    .delete_note(&id)
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  st.orch.emit("note_deleted", json!({ "id": id }));
  Ok(Json(json!({ "ok": true })))
}

// ---------------- Remote Chrome Browser Bridge ----------------

async fn browser_bridge_status(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let clients = st.browser_hub.list_clients().await;
  let token = st
    .db
    .get_browser_bridge_token()
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  let ws_url = format!(
    "{}/ws/browser-bridge",
    st.public_url
      .replace("https://", "wss://")
      .replace("http://", "ws://")
  );
  Ok(Json(json!({
    "connected": !clients.is_empty(),
    "clients": clients,
    "bridgeToken": token,
    "wsUrl": ws_url,
  })))
}

async fn browser_bridge_rotate_token(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let tok = st
    .db
    .rotate_browser_bridge_token()
    .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
  Ok(Json(json!({ "bridgeToken": tok })))
}

async fn browser_bridge_command(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
  Json(req): Json<BrowserCommandRequest>,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  let res = st
    .browser_hub
    .send_rpc(req.client_id.as_deref(), &req.method, req.params, 25)
    .await
    .map_err(|e| err(StatusCode::BAD_GATEWAY, e))?;
  Ok(Json(json!({ "ok": true, "result": res })))
}

#[derive(Deserialize)]
struct BridgeWsQuery {
  #[serde(default)]
  token: Option<String>,
  #[serde(default)]
  label: Option<String>,
  #[serde(default)]
  version: Option<String>,
}

async fn ws_browser_bridge(
  ws: WebSocketUpgrade,
  State(st): State<Arc<AppState>>,
  Query(q): Query<BridgeWsQuery>,
) -> Response {
  let expected = st.db.get_browser_bridge_token().unwrap_or_default();
  let pre_authed = q
    .token
    .as_deref()
    .is_some_and(|t| !expected.is_empty() && constant_time_eq(t.as_bytes(), expected.as_bytes()));
  let label = q.label.unwrap_or_else(|| "Chrome Extension".to_string());
  let ver = q.version.unwrap_or_else(|| "0.3.0".to_string());
  let pass_expected = if pre_authed { String::new() } else { expected };
  let orch = Arc::clone(&st.orch);
  let hub = st.browser_hub.clone();
  ws.on_upgrade(move |socket| async move {
    hub
      .handle_socket(socket, pass_expected, label, ver, move || {
        orch.emit("browser_bridge_changed", json!({ "ts": now_ms() }));
      })
      .await;
  })
}

// ---------------- Push Test & Realtime Event Stream ----------------

async fn push_test(
  State(st): State<Arc<AppState>>,
  headers: HeaderMap,
) -> Result<Json<Value>, ApiErr> {
  let _ = require_auth(&st, &headers)?;
  st.ntfy
    .send(
      "云端叠号推送链路已打通",
      "首尔核心 → 东京 ntfy → 手机免代理直推验证成功！",
      3,
      "white_check_mark,rocket",
      Some("/"),
    )
    .await
    .map_err(|e| err(StatusCode::BAD_GATEWAY, e))?;
  Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
struct WsQuery {
  token: String,
}

async fn ws_events(
  ws: WebSocketUpgrade,
  State(st): State<Arc<AppState>>,
  Query(q): Query<WsQuery>,
) -> Response {
  let Ok(Some(_)) = st.db.verify_device_token(&q.token) else {
    return (StatusCode::UNAUTHORIZED, "unauthorized").into_response();
  };
  let mut rx = st.events_tx.subscribe();
  ws.on_upgrade(move |socket: WebSocket| async move {
    let (mut tx, mut ws_rx) = socket.split();
    let _ = tx
      .send(Message::Text(json!({"type": "connected", "ts": now_ms()}).to_string()))
      .await;
    let send_task = tokio::spawn(async move {
      while let Ok(msg) = rx.recv().await {
        if tx.send(Message::Text(msg)).await.is_err() {
          break;
        }
      }
    });
    while let Some(Ok(msg)) = ws_rx.next().await {
      if matches!(msg, Message::Close(_)) {
        break;
      }
    }
    send_task.abort();
  })
}
