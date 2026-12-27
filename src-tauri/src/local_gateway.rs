// SPDX-License-Identifier: MITNC-1.1
// Copyright (c) 2026 ZOO98
//
// ZOO98 Open-Source Local HTTP API Gateway (Web-Protocol Reverse Proxy)
// Exposes logged-in protocol accounts (Muse via side-chat, Hark, Cue, Xiaodou, Dot)
// as standard OpenAI (/v1/models, /v1/chat/completions, /v1/responses),
// Anthropic (/v1/messages), and Muse Multimodal (/v1/images/*, /v1/videos, /v1/media/*)
// HTTP endpoints with multi-account pool round-robin/failover and cooldown protection.

#![cfg_attr(not(desktop), allow(dead_code))]

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use serde_json::{json, Value};
use tauri::AppHandle;
use url::Url;
use uuid::Uuid;

use crate::protocol_client::{DirectUploadAttachment, ProtocolOutcome, ProtocolReply};
use crate::providers::ProviderId;
use crate::session_manager::SessionManager;
use crate::storage::{
  AccountKey, AuthState, GatewayRoutingStrategy, GroupMediaAttachment, LocalGatewayConfig,
  LocalGatewayPool, LocalGatewayPoolTestResult, LocalGatewayStatus,
};

#[cfg(desktop)]
use tokio::io::{AsyncReadExt, AsyncWriteExt};
#[cfg(desktop)]
use tokio::net::{TcpListener, TcpStream};
#[cfg(desktop)]
use tokio::sync::oneshot;

const MAX_GATEWAY_BODY_BYTES: usize = 32 * 1024 * 1024;
const MAX_CACHED_MEDIA_ITEMS: usize = 200;
const MEDIA_TTL_MS: u64 = 24 * 3_600_000;

#[derive(Debug, Clone)]
struct CachedGatewayMedia {
  id: String,
  path: PathBuf,
  mime_type: String,
  kind: String,
  filename: String,
  size_bytes: u64,
  created_at_ms: u64,
}

#[derive(Debug, Clone)]
struct GatewayAccountCandidate {
  key: AccountKey,
  key_str: String,
  alias: String,
  proxy_url: Option<Url>,
  timezone: Option<String>,
  app_data_dir: PathBuf,
  video_cooldown_until_ms: Option<u64>,
}

struct GatewayMediaResult {
  id: String,
  url: String,
  mime_type: String,
  kind: String,
  filename: String,
  b64_data: Option<String>,
}

pub struct LocalGatewayRuntime {
  running: AtomicBool,
  total_requests: AtomicU64,
  last_error: StdMutex<Option<String>>,
  #[cfg(desktop)]
  server_stop: StdMutex<Option<oneshot::Sender<()>>>,
  #[cfg(desktop)]
  server_handle: tokio::sync::Mutex<Option<tauri::async_runtime::JoinHandle<()>>>,
  rr_counters: StdMutex<HashMap<String, usize>>,
  last_used_ms: StdMutex<HashMap<String, u64>>,
  cooldown_until_ms: StdMutex<HashMap<String, u64>>,
  media_index: StdMutex<HashMap<String, CachedGatewayMedia>>,
  video_jobs: StdMutex<HashMap<String, Value>>,
}

impl LocalGatewayRuntime {
  fn new() -> Self {
    Self {
      running: AtomicBool::new(false),
      total_requests: AtomicU64::new(0),
      last_error: StdMutex::new(None),
      #[cfg(desktop)]
      server_stop: StdMutex::new(None),
      #[cfg(desktop)]
      server_handle: tokio::sync::Mutex::new(None),
      rr_counters: StdMutex::new(HashMap::new()),
      last_used_ms: StdMutex::new(HashMap::new()),
      cooldown_until_ms: StdMutex::new(HashMap::new()),
      media_index: StdMutex::new(HashMap::new()),
      video_jobs: StdMutex::new(HashMap::new()),
    }
  }

  fn cooling_account_count(&self, now: u64) -> usize {
    let Ok(mut guard) = self.cooldown_until_ms.lock() else {
      return 0;
    };
    guard.retain(|_, &mut until| until > now);
    guard.len()
  }

  fn is_cooling(&self, key_str: &str, now: u64) -> bool {
    let Ok(guard) = self.cooldown_until_ms.lock() else {
      return false;
    };
    guard.get(key_str).is_some_and(|&until| until > now)
  }

  fn mark_cooldown(&self, key_str: &str, secs: u64) {
    let now = now_epoch_ms();
    let until = now.saturating_add(secs.clamp(5, 86_400) * 1000);
    if let Ok(mut guard) = self.cooldown_until_ms.lock() {
      guard.insert(key_str.to_string(), until);
    }
  }

  fn mark_used(&self, key_str: &str) {
    let now = now_epoch_ms();
    if let Ok(mut guard) = self.last_used_ms.lock() {
      guard.insert(key_str.to_string(), now);
    }
  }

  fn last_used(&self, key_str: &str) -> u64 {
    self
      .last_used_ms
      .lock()
      .ok()
      .and_then(|g| g.get(key_str).copied())
      .unwrap_or(0)
  }

  fn next_rr_index(&self, pool_id: &str, len: usize) -> usize {
    if len <= 1 {
      return 0;
    }
    if let Ok(mut guard) = self.rr_counters.lock() {
      let cur = guard.entry(pool_id.to_string()).or_insert(0);
      let idx = *cur % len;
      *cur = cur.wrapping_add(1);
      idx
    } else {
      0
    }
  }

  fn register_media(&self, item: CachedGatewayMedia) {
    let now = now_epoch_ms();
    if let Ok(mut guard) = self.media_index.lock() {
      guard.retain(|_, v| now.saturating_sub(v.created_at_ms) <= MEDIA_TTL_MS && v.path.is_file());
      if guard.len() >= MAX_CACHED_MEDIA_ITEMS {
        if let Some(oldest_key) = guard
          .iter()
          .min_by_key(|(_, v)| v.created_at_ms)
          .map(|(k, _)| k.clone())
        {
          if let Some(old) = guard.remove(&oldest_key) {
            let _ = std::fs::remove_file(old.path);
          }
        }
      }
      guard.insert(item.id.clone(), item);
    }
  }

  fn get_media(&self, id: &str) -> Option<CachedGatewayMedia> {
    let guard = self.media_index.lock().ok()?;
    guard.get(id).cloned()
  }

  fn store_video_job(&self, id: String, job: Value) {
    if let Ok(mut guard) = self.video_jobs.lock() {
      if guard.len() >= 120 {
        if let Some(k) = guard.keys().next().cloned() {
          guard.remove(&k);
        }
      }
      guard.insert(id, job);
    }
  }

  fn get_video_job(&self, id: &str) -> Option<Value> {
    self.video_jobs.lock().ok()?.get(id).cloned()
  }
}

fn global_runtime() -> Arc<LocalGatewayRuntime> {
  static RT: OnceLock<Arc<LocalGatewayRuntime>> = OnceLock::new();
  Arc::clone(RT.get_or_init(|| Arc::new(LocalGatewayRuntime::new())))
}

fn now_epoch_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_millis() as u64)
    .unwrap_or(0)
}

fn now_epoch_secs() -> u64 {
  now_epoch_ms() / 1000
}

fn generate_gateway_api_key() -> String {
  format!("sk-dh-{}", Uuid::new_v4().simple())
}

fn sanitize_gateway_config(
  mut cfg: LocalGatewayConfig,
  existing_key: &str,
  regenerate_key: bool,
) -> LocalGatewayConfig {
  if cfg.port < 1024 {
    cfg.port = crate::storage::default_local_gateway_port();
  }
  cfg.min_account_interval_secs = cfg.min_account_interval_secs.min(600);
  cfg.error_cooldown_secs = cfg.error_cooldown_secs.clamp(5, 3600);
  if regenerate_key || (cfg.api_key.trim().is_empty() && existing_key.trim().is_empty()) {
    cfg.api_key = generate_gateway_api_key();
  } else if cfg.api_key.trim().is_empty() {
    cfg.api_key = existing_key.trim().to_string();
  } else {
    cfg.api_key = cfg.api_key.trim().to_string();
  }
  let mut seen_pool_ids = HashSet::new();
  let mut cleaned_pools = Vec::new();
  for mut p in cfg.pools {
    p.id = p.id.trim().to_string();
    if p.id.is_empty() || !seen_pool_ids.insert(p.id.clone()) {
      p.id = format!("pool_{}", &Uuid::new_v4().simple().to_string()[..12]);
      seen_pool_ids.insert(p.id.clone());
    }
    p.name = p.name.trim().chars().take(60).collect();
    p.model_alias = p.model_alias.trim().chars().take(80).collect();
    if p.model_alias.is_empty() {
      continue;
    }
    if p.name.is_empty() {
      p.name = p.model_alias.clone();
    }
    let mut seen_keys = HashSet::new();
    p.account_keys = p
      .account_keys
      .into_iter()
      .map(|k| k.trim().to_string())
      .filter(|k| !k.is_empty() && seen_keys.insert(k.clone()))
      .collect();
    if !p.account_keys.is_empty() {
      cleaned_pools.push(p);
    }
  }
  cfg.pools = cleaned_pools;
  cfg
}

pub async fn get_status(mgr: &Arc<SessionManager>) -> LocalGatewayStatus {
  let cfg = {
    let locked = mgr.inner.lock().await;
    locked.store.settings.local_gateway.clone()
  };
  build_status(&cfg)
}

fn build_status(cfg: &LocalGatewayConfig) -> LocalGatewayStatus {
  let rt = global_runtime();
  let port = if cfg.port >= 1024 {
    cfg.port
  } else {
    crate::storage::default_local_gateway_port()
  };
  let lan_urls = if cfg.allow_lan {
    crate::sync_bundle::detect_lan_ipv4()
      .map(|ip| vec![format!("http://{ip}:{port}/v1")])
      .unwrap_or_default()
  } else {
    Vec::new()
  };
  let now = now_epoch_ms();
  LocalGatewayStatus {
    supported: cfg!(desktop),
    enabled: cfg.enabled,
    running: rt.running.load(Ordering::SeqCst),
    port,
    allow_lan: cfg.allow_lan,
    api_key: cfg.api_key.clone(),
    media_enabled: cfg.media_enabled,
    min_account_interval_secs: cfg.min_account_interval_secs,
    error_cooldown_secs: cfg.error_cooldown_secs,
    cooling_accounts: rt.cooling_account_count(now),
    base_url: format!("http://127.0.0.1:{port}/v1"),
    lan_urls,
    active_pools: cfg.pools.iter().filter(|p| p.enabled).count(),
    total_requests: rt.total_requests.load(Ordering::Relaxed),
    last_error: rt.last_error.lock().ok().and_then(|g| g.clone()),
  }
}

pub async fn start_if_enabled(app: AppHandle, mgr: Arc<SessionManager>) {
  #[cfg(desktop)]
  {
    let cfg = {
      let mut locked = mgr.inner.lock().await;
      let mut gw = locked.store.settings.local_gateway.clone();
      if gw.enabled && gw.api_key.trim().is_empty() {
        gw.api_key = generate_gateway_api_key();
        locked.store.settings.local_gateway = gw.clone();
        let _ = locked.persist_metadata();
      }
      gw
    };
    reconfigure_server(app, mgr, cfg).await;
  }
  #[cfg(not(desktop))]
  {
    let _ = (app, mgr);
  }
}

pub fn stop_global() {
  #[cfg(desktop)]
  {
    let rt = global_runtime();
    if let Ok(mut sg) = rt.server_stop.lock() {
      if let Some(tx) = sg.take() {
        let _ = tx.send(());
      }
    }
    rt.running.store(false, Ordering::SeqCst);
  }
}

pub async fn update_config(
  app: &AppHandle,
  mgr: &Arc<SessionManager>,
  config: LocalGatewayConfig,
  regenerate_key: bool,
) -> Result<LocalGatewayStatus, String> {
  #[cfg(not(desktop))]
  {
    let _ = (app, mgr, config, regenerate_key);
    return Err("移动端暂不支持开启本地 HTTP API 网关".to_string());
  }
  #[cfg(desktop)]
  {
    let (next_cfg, snap) = {
      let mut locked = mgr.inner.lock().await;
      let prev_key = locked.store.settings.local_gateway.api_key.clone();
      let clean = sanitize_gateway_config(config, &prev_key, regenerate_key);
      locked.store.settings.local_gateway = clean.clone();
      locked.persist_metadata()?;
      mgr.mark_store_dirty();
      (clean, SessionManager::snapshot_from_locked(&locked))
    };
    mgr.emit_snapshot(app, &snap);
    reconfigure_server(app.clone(), Arc::clone(mgr), next_cfg.clone()).await;
    Ok(build_status(&next_cfg))
  }
}

pub async fn test_pool(
  app: &AppHandle,
  mgr: &Arc<SessionManager>,
  pool_id: &str,
) -> Result<LocalGatewayPoolTestResult, String> {
  let started = Instant::now();
  let cfg = {
    let locked = mgr.inner.lock().await;
    locked.store.settings.local_gateway.clone()
  };
  let pool = cfg
    .pools
    .iter()
    .find(|p| p.id == pool_id.trim())
    .cloned()
    .ok_or_else(|| format!("未找到账号池「{pool_id}」"))?;
  let res = dispatch_pool_request(
    app,
    mgr,
    &cfg,
    &pool,
    "请仅回复 OK",
    &[],
    false,
    false,
    None,
  )
  .await;
  let latency_ms = started.elapsed().as_millis() as u64;
  match res {
    Ok((candidate, reply)) => {
      let preview: String = reply.text.trim().chars().take(120).collect();
      Ok(LocalGatewayPoolTestResult {
        ok: true,
        account_label: Some(format!(
          "{} · {}",
          candidate.key.provider_id.as_str(),
          candidate.alias
        )),
        reply_preview: Some(if preview.is_empty() {
          "(空文本回复)".to_string()
        } else {
          preview
        }),
        latency_ms,
        error: None,
      })
    }
    Err((_, err)) => Ok(LocalGatewayPoolTestResult {
      ok: false,
      account_label: None,
      reply_preview: None,
      latency_ms,
      error: Some(err),
    }),
  }
}

#[cfg(desktop)]
async fn reconfigure_server(app: AppHandle, mgr: Arc<SessionManager>, cfg: LocalGatewayConfig) {
  let rt = global_runtime();
  if let Ok(mut sg) = rt.server_stop.lock() {
    if let Some(tx) = sg.take() {
      let _ = tx.send(());
    }
  }
  if let Some(handle) = rt.server_handle.lock().await.take() {
    handle.abort();
    let _ = handle.await;
  }
  rt.running.store(false, Ordering::SeqCst);
  if let Ok(mut err_g) = rt.last_error.lock() {
    *err_g = None;
  }
  if !cfg.enabled {
    return;
  }

  let bind_host = if cfg.allow_lan { "0.0.0.0" } else { "127.0.0.1" };
  let port = if cfg.port >= 1024 {
    cfg.port
  } else {
    crate::storage::default_local_gateway_port()
  };
  let bind_addr = format!("{bind_host}:{port}");
  let listener = match TcpListener::bind(&bind_addr).await {
    Ok(l) => l,
    Err(err) => {
      if let Ok(mut err_g) = rt.last_error.lock() {
        *err_g = Some(format!("绑定本地 API 网关地址 {bind_addr} 失败: {err}"));
      }
      return;
    }
  };

  let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
  if let Ok(mut sg) = rt.server_stop.lock() {
    *sg = Some(stop_tx);
  }
  rt.running.store(true, Ordering::SeqCst);
  let rt_loop = Arc::clone(&rt);
  let handle = tauri::async_runtime::spawn(async move {
    loop {
      tokio::select! {
        _ = &mut stop_rx => break,
        accepted = listener.accept() => {
          match accepted {
            Ok((stream, _)) => {
              let app_conn = app.clone();
              let mgr_conn = Arc::clone(&mgr);
              let rt_conn = Arc::clone(&rt_loop);
              tauri::async_runtime::spawn(async move {
                let _ = handle_gateway_connection(stream, app_conn, mgr_conn, rt_conn).await;
              });
            }
            Err(err) => {
              if let Ok(mut err_g) = rt_loop.last_error.lock() {
                *err_g = Some(format!("本地 API 网关接收连接失败: {err}"));
              }
              break;
            }
          }
        }
      }
    }
    rt_loop.running.store(false, Ordering::SeqCst);
  });
  *rt.server_handle.lock().await = Some(handle);
}

// ============================================================================
// Account & Pool Resolution + Protocol Dispatch
// ============================================================================

fn parse_account_key_spec(raw: &str) -> Option<AccountKey> {
  let trimmed = raw.trim();
  let (pid_str, uuid_str) = trimmed
    .split_once("::")
    .or_else(|| trimmed.split_once(':'))?;
  let pid = ProviderId::parse(pid_str.trim())?;
  let uuid = uuid_str.trim();
  if uuid.is_empty() {
    return None;
  }
  Some(AccountKey {
    provider_id: pid,
    uuid: uuid.to_string(),
  })
}

fn is_supported_gateway_provider(pid: &ProviderId) -> bool {
  pid.is_muse() || pid.is_hark() || pid.is_cue() || pid.is_xiaodou() || pid.is_dot() || pid.is_gemini()
}

fn is_rate_limit_or_quota_error(msg: &str) -> bool {
  let low = msg.to_ascii_lowercase();
  low.contains("429")
    || low.contains("rate limit")
    || low.contains("too many requests")
    || low.contains("quota")
    || low.contains("限流")
    || low.contains("限额")
    || low.contains("额度")
    || low.contains("cooldown")
    || low.contains("冷却")
}

async fn resolve_pool_for_model(
  mgr: &Arc<SessionManager>,
  cfg: &LocalGatewayConfig,
  model: &str,
  require_muse: bool,
) -> Result<LocalGatewayPool, String> {
  let m = model.trim();
  let m_low = m.to_ascii_lowercase();

  // 1. Exact pool alias / id / name match
  if !m.is_empty() {
    if let Some(p) = cfg.pools.iter().find(|p| {
      p.enabled
        && (p.model_alias.eq_ignore_ascii_case(m)
          || p.id.eq_ignore_ascii_case(m)
          || p.name.eq_ignore_ascii_case(m))
    }) {
      return Ok(p.clone());
    }
  }

  // 2. Direct single-account spec: "muse::uuid" or "muse:alias"
  if let Some((pid_raw, rest)) = m.split_once("::").or_else(|| m.split_once(':')) {
    if let Some(pid) = ProviderId::parse(pid_raw.trim()) {
      if is_supported_gateway_provider(&pid) {
        let locked = mgr.inner.lock().await;
        let rest_low = rest.trim().to_ascii_lowercase();
        if let Some(acc) = locked.store.accounts.iter().find(|a| {
          a.provider_id == pid
            && a.auth_state == AuthState::Authenticated
            && (a.uuid.eq_ignore_ascii_case(rest.trim())
              || a.alias.to_lowercase() == rest_low)
        }) {
          let key_str = format!("{}::{}", acc.provider_id.as_str(), acc.uuid);
          return Ok(LocalGatewayPool {
            id: format!("direct:{key_str}"),
            name: acc.alias.clone(),
            model_alias: m.to_string(),
            enabled: true,
            strategy: GatewayRoutingStrategy::Failover,
            account_keys: vec![key_str],
          });
        }
      }
    }
  }

  // 3. Built-in Muse / default alias fallback
  let is_muse_alias = require_muse
    || m_low.is_empty()
    || matches!(
      m_low.as_str(),
      "default" | "auto" | "muse" | "muse-chat" | "muse-image" | "muse-video" | "muse-video-2"
    );

  if is_muse_alias {
    if let Some(p) = cfg.pools.iter().find(|p| {
      p.enabled
        && p.account_keys
          .iter()
          .any(|k| parse_account_key_spec(k).is_some_and(|ak| ak.provider_id.is_muse()))
    }) {
      return Ok(p.clone());
    }
    // Fall back to all authenticated Muse accounts directly
    let muse_keys: Vec<String> = {
      let locked = mgr.inner.lock().await;
      locked
        .store
        .accounts
        .iter()
        .filter(|a| a.provider_id.is_muse() && a.auth_state == AuthState::Authenticated)
        .map(|a| format!("muse::{}", a.uuid))
        .collect()
    };
    if !muse_keys.is_empty() {
      return Ok(LocalGatewayPool {
        id: "builtin:muse-auto".to_string(),
        name: "Muse 自动池".to_string(),
        model_alias: if m.is_empty() {
          "muse".to_string()
        } else {
          m.to_string()
        },
        enabled: true,
        strategy: GatewayRoutingStrategy::RoundRobin,
        account_keys: muse_keys,
      });
    }
  }

  // 4. First enabled pool if model is empty/default
  if m_low.is_empty() || m_low == "default" || m_low == "auto" {
    if let Some(p) = cfg.pools.iter().find(|p| p.enabled) {
      return Ok(p.clone());
    }
  }

  Err(format!(
    "未找到与模型「{m}」匹配的已启用账号池或已登录协议账号（请先在 设置 → API 网关 中建池或登录对应账号）"
  ))
}

async fn resolve_pool_candidates(
  mgr: &Arc<SessionManager>,
  cfg: &LocalGatewayConfig,
  pool: &LocalGatewayPool,
  require_muse: bool,
  is_video_request: bool,
) -> Result<Vec<GatewayAccountCandidate>, String> {
  let rt = global_runtime();
  let now = now_epoch_ms();
  let min_interval_ms = cfg.min_account_interval_secs.saturating_mul(1000);

  let mut raw: Vec<GatewayAccountCandidate> = {
    let locked = mgr.inner.lock().await;
    let app_data_dir = locked.app_data_dir.clone();
    let mut out = Vec::new();
    for ks in &pool.account_keys {
      let Some(ak) = parse_account_key_spec(ks) else {
        continue;
      };
      if !is_supported_gateway_provider(&ak.provider_id) {
        continue;
      }
      if require_muse && !ak.provider_id.is_muse() {
        continue;
      }
      let Some(acc) = locked
        .store
        .accounts
        .iter()
        .find(|a| a.provider_id == ak.provider_id && a.uuid == ak.uuid)
      else {
        continue;
      };
      if acc.auth_state != AuthState::Authenticated {
        continue;
      }
      let proxy_url = SessionManager::resolve_account_effective_proxy(&locked.store, acc).ok().flatten();
      let timezone = acc.timezone.clone().or_else(|| {
        acc.proxy_pool_id.as_deref().and_then(|pid| {
          locked
            .store
            .proxy_pools
            .iter()
            .find(|p| p.id == pid)
            .and_then(|p| p.timezone.clone())
        })
      });
      out.push(GatewayAccountCandidate {
        key: ak.clone(),
        key_str: format!("{}::{}", ak.provider_id.as_str(), ak.uuid),
        alias: acc.alias.clone(),
        proxy_url,
        timezone,
        app_data_dir: app_data_dir.clone(),
        video_cooldown_until_ms: acc.video_quota_cooldown_until_ms,
      });
    }
    out
  };

  if raw.is_empty() {
    return Err(if require_muse {
      "账号池内没有已登录的 Muse 账号".to_string()
    } else {
      "账号池内没有已登录的可用协议账号".to_string()
    });
  }

  // Filter out accounts in active error cooldown or Muse video quota cooldown
  raw.retain(|c| {
    if rt.is_cooling(&c.key_str, now) {
      return false;
    }
    if is_video_request
      && c.key.provider_id.is_muse()
      && c.video_cooldown_until_ms.is_some_and(|u| u > now)
    {
      return false;
    }
    true
  });

  if raw.is_empty() {
    return Err("池内所有可用账号当前均处于冷却期，请稍后重试".to_string());
  }

  // Apply routing strategy
  if pool.strategy == GatewayRoutingStrategy::RoundRobin && raw.len() > 1 {
    let start = rt.next_rr_index(&pool.id, raw.len());
    raw.rotate_left(start);
  }

  // Prefer accounts whose min_account_interval_secs has elapsed
  if min_interval_ms > 0 && raw.len() > 1 {
    let (ready, busy): (Vec<_>, Vec<_>) = raw
      .into_iter()
      .partition(|c| now.saturating_sub(rt.last_used(&c.key_str)) >= min_interval_ms);
    let mut ordered = ready;
    let mut busy_sorted = busy;
    busy_sorted.sort_by_key(|c| rt.last_used(&c.key_str));
    ordered.extend(busy_sorted);
    raw = ordered;
  }

  Ok(raw)
}

async fn send_to_candidate(
  app: &AppHandle,
  mgr: &Arc<SessionManager>,
  candidate: &GatewayAccountCandidate,
  prompt: &str,
  attachments: &[DirectUploadAttachment],
  progress_tx: Option<tokio::sync::mpsc::UnboundedSender<String>>,
) -> ProtocolOutcome<ProtocolReply> {
  let cookie_header = match mgr
    .read_protocol_cookie_header_for_key(app, &candidate.key)
    .await
  {
    Ok(c) if !c.trim().is_empty() => c,
    Ok(_) => return ProtocolOutcome::NeedsAuth(format!("账号「{}」缺少登录 Cookie", candidate.alias)),
    Err(err) => {
      return ProtocolOutcome::FallbackWebView(format!(
        "账号「{}」读取 Cookie 失败: {err}",
        candidate.alias
      ))
    }
  };

  let key = &candidate.key;
  if key.provider_id.is_muse() {
    Box::pin(mgr.send_muse_side_chat_with_tracking(
      key,
      "叠号 API 网关旁聊",
      candidate.proxy_url.as_ref(),
      &cookie_header,
      prompt,
      attachments,
      progress_tx,
      None,
    ))
    .await
  } else if key.provider_id.is_hark() {
    Box::pin(crate::protocol_hark::send_and_poll_reply(
      candidate.proxy_url.as_ref(),
      &cookie_header,
      candidate.timezone.as_deref(),
      prompt,
      attachments,
      None,
      progress_tx,
      None,
    ))
    .await
  } else if key.provider_id.is_cue() {
    let _cue_guard = mgr.acquire_cue_ws_turn(&key.uuid).await;
    Box::pin(crate::protocol_cue::send_and_stream_reply_with_attachments(
      candidate.proxy_url.as_ref(),
      &cookie_header,
      candidate.timezone.as_deref(),
      prompt,
      attachments,
      None,
      progress_tx,
    ))
    .await
  } else if key.provider_id.is_xiaodou() {
    Box::pin(crate::protocol_xiaodou::send_and_stream_reply_with_attachments(
      candidate.proxy_url.as_ref(),
      &cookie_header,
      prompt,
      attachments,
      true,
      progress_tx,
      None,
    ))
    .await
  } else if key.provider_id.is_dot() {
    let profile_dir = candidate.app_data_dir.join("profiles").join(&key.uuid);
    match Box::pin(
      crate::protocol_dot::send_and_stream_reply_with_attachments_and_meta(
        &profile_dir,
        candidate.proxy_url.as_ref(),
        &cookie_header,
        prompt,
        attachments,
        None,
        progress_tx,
        None,
        false,
      ),
    )
    .await
    {
      ProtocolOutcome::Ok(res) => ProtocolOutcome::Ok(res.reply),
      ProtocolOutcome::NeedsAuth(m) => ProtocolOutcome::NeedsAuth(m),
      ProtocolOutcome::FallbackWebView(m) => ProtocolOutcome::FallbackWebView(m),
      ProtocolOutcome::NeedsApproval {
        partial_text,
        thread_url,
        approval,
      } => ProtocolOutcome::NeedsApproval {
        partial_text,
        thread_url,
        approval,
      },
    }
  } else if key.provider_id.is_gemini() {
    let profile_dir = candidate.app_data_dir.join("profiles").join(&key.uuid);
    Box::pin(crate::protocol_gemini::send_and_stream_reply(
      &profile_dir,
      &key.uuid,
      candidate.proxy_url.as_ref(),
      &cookie_header,
      prompt,
      attachments,
      None,
      progress_tx,
    ))
    .await
  } else {
    ProtocolOutcome::FallbackWebView(format!(
      "网关暂不支持该协议平台: {}",
      key.provider_id.as_str()
    ))
  }
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_pool_request(
  app: &AppHandle,
  mgr: &Arc<SessionManager>,
  cfg: &LocalGatewayConfig,
  pool: &LocalGatewayPool,
  prompt: &str,
  attachments: &[DirectUploadAttachment],
  require_muse: bool,
  is_video_request: bool,
  progress_tx: Option<tokio::sync::mpsc::UnboundedSender<String>>,
) -> Result<(GatewayAccountCandidate, ProtocolReply), (u16, String)> {
  let candidates = resolve_pool_candidates(mgr, cfg, pool, require_muse, is_video_request)
    .await
    .map_err(|e| (503u16, e))?;

  let rt = global_runtime();
  let cooldown_secs = cfg.error_cooldown_secs.clamp(5, 3600);
  let mut last_err = String::new();

  for candidate in candidates {
    rt.mark_used(&candidate.key_str);
    let outcome = send_to_candidate(
      app,
      mgr,
      &candidate,
      prompt,
      attachments,
      progress_tx.clone(),
    )
    .await;

    match outcome {
      ProtocolOutcome::Ok(reply) => {
        // Check Muse video quota exhaustion and auto-failover!
        if is_video_request
          && candidate.key.provider_id.is_muse()
          && !reply.media.iter().any(|m| m.kind == "video")
          && crate::protocol_muse::classify_muse_video_limit(&reply.text).is_some()
        {
          let reason = reply.text.trim().to_string();
          mgr
            .mark_muse_video_quota_cooldown_with_reason(app, &candidate.key.uuid, Some(&reason))
            .await;
          rt.mark_cooldown(&candidate.key_str, cooldown_secs);
          last_err = format!("Muse 账号「{}」视频额度受限: {}", candidate.alias, reason);
          continue;
        }
        if is_video_request
          && candidate.key.provider_id.is_muse()
          && reply.media.iter().any(|m| m.kind == "video")
        {
          mgr.record_muse_video_success(app, &candidate.key.uuid).await;
        }
        return Ok((candidate, reply));
      }
      ProtocolOutcome::NeedsAuth(msg) => {
        rt.mark_cooldown(&candidate.key_str, cooldown_secs.max(120));
        last_err = format!("账号「{}」需要重新登录: {msg}", candidate.alias);
      }
      ProtocolOutcome::NeedsApproval { partial_text, .. } => {
        if !partial_text.trim().is_empty() {
          return Ok((
            candidate,
            ProtocolReply {
              text: partial_text,
              media: Vec::new(),
              thread_url: None,
            },
          ));
        }
        last_err = format!("账号「{}」触发平台审批拦截，请切换其他账号", candidate.alias);
      }
      ProtocolOutcome::FallbackWebView(msg) => {
        if is_rate_limit_or_quota_error(&msg) {
          rt.mark_cooldown(&candidate.key_str, cooldown_secs);
        } else {
          rt.mark_cooldown(&candidate.key_str, cooldown_secs.min(30));
        }
        last_err = format!("账号「{}」协议调用失败: {msg}", candidate.alias);
      }
    }
  }

  Err((
    503,
    if last_err.is_empty() {
      "所有候选账号均不可用".to_string()
    } else {
      last_err
    },
  ))
}

// ============================================================================
// Media Materialization (/v1/media/{id})
// ============================================================================

fn mime_to_ext(mime: &str, kind: &str) -> &'static str {
  let low = mime.to_ascii_lowercase();
  if low.contains("mp4") {
    "mp4"
  } else if low.contains("webm") {
    "webm"
  } else if low.contains("quicktime") {
    "mov"
  } else if low.contains("png") {
    "png"
  } else if low.contains("jpeg") || low.contains("jpg") {
    "jpg"
  } else if low.contains("webp") {
    "webp"
  } else if low.contains("gif") {
    "gif"
  } else if low.contains("mpeg") || low.contains("mp3") {
    "mp3"
  } else if low.contains("wav") {
    "wav"
  } else if kind == "video" {
    "mp4"
  } else if kind == "audio" {
    "mp3"
  } else {
    "png"
  }
}

fn decode_data_url(data_url: &str) -> Option<(String, Vec<u8>)> {
  let rest = data_url.strip_prefix("data:")?;
  let (meta, payload) = rest.split_once(',')?;
  let mime = meta
    .split(';')
    .next()
    .map(str::trim)
    .filter(|s| !s.is_empty())
    .unwrap_or("application/octet-stream")
    .to_string();
  if meta.to_ascii_lowercase().contains(";base64") {
    let bytes = base64::engine::general_purpose::STANDARD
      .decode(payload.trim())
      .ok()?;
    Some((mime, bytes))
  } else {
    Some((mime, payload.as_bytes().to_vec()))
  }
}

async fn materialize_reply_media(
  app: &AppHandle,
  mgr: &Arc<SessionManager>,
  candidate: &GatewayAccountCandidate,
  media_items: &[GroupMediaAttachment],
  base_origin: &str,
  api_key: &str,
  include_b64: bool,
) -> Vec<GatewayMediaResult> {
  let rt = global_runtime();
  let media_dir = candidate.app_data_dir.join("gateway_media");
  let _ = std::fs::create_dir_all(&media_dir);
  let mut out = Vec::new();
  let mut cookie_cache: Option<String> = None;

  for item in media_items {
    let mut bytes_opt: Option<Vec<u8>> = None;
    let mut mime = item
      .mime_type
      .clone()
      .unwrap_or_else(|| match item.kind.as_str() {
        "video" => "video/mp4".to_string(),
        "audio" => "audio/mpeg".to_string(),
        _ => "image/png".to_string(),
      });

    if let Some(ref lp) = item.local_path {
      if let Ok(b) = std::fs::read(lp) {
        if !b.is_empty() {
          bytes_opt = Some(b);
        }
      }
    }
    if bytes_opt.is_none() && item.url.starts_with("data:") {
      if let Some((m, b)) = decode_data_url(&item.url) {
        mime = m;
        bytes_opt = Some(b);
      }
    }
    if bytes_opt.is_none()
      && (item.url.starts_with("https://") || item.url.starts_with("http://"))
    {
      if cookie_cache.is_none() {
        cookie_cache = mgr
          .read_protocol_cookie_header_for_key(app, &candidate.key)
          .await
          .ok();
      }
      if let Some((b, fetched_mime)) = crate::protocol_client::fetch_media_bytes_with_limit(
        candidate.proxy_url.as_ref(),
        &candidate.key.provider_id,
        cookie_cache.as_deref().unwrap_or(""),
        &item.url,
        &mime,
        if item.kind == "video" {
          150 * 1024 * 1024
        } else {
          30 * 1024 * 1024
        },
        60,
      )
      .await
      {
        if !fetched_mime.is_empty() {
          mime = fetched_mime;
        }
        bytes_opt = Some(b);
      }
    }

    if let Some(bytes) = bytes_opt {
      let id = format!("m_{}", &Uuid::new_v4().simple().to_string()[..16]);
      let ext = mime_to_ext(&mime, &item.kind);
      let filename = item
        .name
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("{id}.{ext}"));
      let file_path = media_dir.join(format!("{id}.{ext}"));
      if std::fs::write(&file_path, &bytes).is_ok() {
        let size_bytes = bytes.len() as u64;
        let b64_data = if include_b64 && bytes.len() <= 20 * 1024 * 1024 {
          Some(base64::engine::general_purpose::STANDARD.encode(&bytes))
        } else {
          None
        };
        rt.register_media(CachedGatewayMedia {
          id: id.clone(),
          path: file_path,
          mime_type: mime.clone(),
          kind: item.kind.clone(),
          filename: filename.clone(),
          size_bytes,
          created_at_ms: now_epoch_ms(),
        });
        let media_url = if api_key.is_empty() {
          format!("{base_origin}/v1/media/{id}")
        } else {
          format!("{base_origin}/v1/media/{id}?key={api_key}")
        };
        out.push(GatewayMediaResult {
          id,
          url: media_url,
          mime_type: mime,
          kind: item.kind.clone(),
          filename,
          b64_data,
        });
      }
    } else if item.url.starts_with("http://") || item.url.starts_with("https://") {
      out.push(GatewayMediaResult {
        id: format!("ext_{}", &Uuid::new_v4().simple().to_string()[..10]),
        url: item.url.clone(),
        mime_type: mime,
        kind: item.kind.clone(),
        filename: item.name.clone().unwrap_or_else(|| "media".to_string()),
        b64_data: None,
      });
    }
  }
  out
}

// ============================================================================
// Prompt & Attachment Parsing Helpers
// ============================================================================

fn data_url_or_b64_to_attachment(
  raw: &str,
  default_name: &str,
  default_mime: &str,
) -> Option<DirectUploadAttachment> {
  let trimmed = raw.trim();
  if trimmed.is_empty() {
    return None;
  }
  if let Some((mime, bytes)) = decode_data_url(trimmed) {
    let ext = mime_to_ext(&mime, "image");
    let b64 = base64::engine::general_purpose::STANDARD.encode(&bytes);
    return Some(DirectUploadAttachment {
      name: format!("{default_name}.{ext}"),
      mime_type: mime,
      size: bytes.len(),
      data_base64: b64,
      local_path: None,
      extracted_text: None,
    });
  }
  if let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(trimmed) {
    if !bytes.is_empty() {
      return Some(DirectUploadAttachment {
        name: default_name.to_string(),
        mime_type: default_mime.to_string(),
        size: bytes.len(),
        data_base64: trimmed.to_string(),
        local_path: None,
        extracted_text: None,
      });
    }
  }
  None
}

async fn fetch_url_to_attachment(url_str: &str, default_name: &str) -> Option<DirectUploadAttachment> {
  let trimmed = url_str.trim();
  if trimmed.starts_with("data:") {
    return data_url_or_b64_to_attachment(trimmed, default_name, "image/png");
  }
  if !(trimmed.starts_with("http://") || trimmed.starts_with("https://")) {
    return None;
  }
  let client = crate::platform::new_reqwest_client_builder_with_alpn(true)
    .timeout(Duration::from_secs(25))
    .build()
    .ok()?;
  let resp = client.get(trimmed).send().await.ok()?;
  if !resp.status().is_success() {
    return None;
  }
  let mime = resp
    .headers()
    .get(reqwest::header::CONTENT_TYPE)
    .and_then(|v| v.to_str().ok())
    .and_then(|s| s.split(';').next())
    .map(str::trim)
    .filter(|s| !s.is_empty())
    .unwrap_or("application/octet-stream")
    .to_string();
  let bytes = resp.bytes().await.ok()?;
  if bytes.is_empty() || bytes.len() > 25 * 1024 * 1024 {
    return None;
  }
  let ext = mime_to_ext(&mime, if mime.starts_with("video/") { "video" } else { "image" });
  Some(DirectUploadAttachment {
    name: format!("{default_name}.{ext}"),
    mime_type: mime,
    size: bytes.len(),
    data_base64: base64::engine::general_purpose::STANDARD.encode(&bytes),
    local_path: None,
    extracted_text: None,
  })
}

async fn extract_chat_prompt_and_attachments(
  messages: &[Value],
  top_system: Option<&str>,
) -> (String, Vec<DirectUploadAttachment>) {
  let mut system_parts: Vec<String> = Vec::new();
  if let Some(sys) = top_system.map(str::trim).filter(|s| !s.is_empty()) {
    system_parts.push(sys.to_string());
  }
  let mut turns: Vec<(String, String)> = Vec::new();
  let mut attachments: Vec<DirectUploadAttachment> = Vec::new();
  let mut att_idx = 0usize;

  for msg in messages {
    let role = msg
      .get("role")
      .and_then(Value::as_str)
      .unwrap_or("user")
      .trim()
      .to_ascii_lowercase();
    let mut text_parts: Vec<String> = Vec::new();
    match msg.get("content") {
      Some(Value::String(s)) => {
        if !s.trim().is_empty() {
          text_parts.push(s.clone());
        }
      }
      Some(Value::Array(arr)) => {
        for part in arr {
          let ptype = part.get("type").and_then(Value::as_str).unwrap_or("");
          match ptype {
            "text" | "input_text" | "output_text" => {
              if let Some(t) = part.get("text").and_then(Value::as_str) {
                if !t.trim().is_empty() {
                  text_parts.push(t.to_string());
                }
              }
            }
            "image_url" | "input_image" => {
              let u = part
                .get("image_url")
                .and_then(|v| v.as_str().or_else(|| v.get("url").and_then(Value::as_str)))
                .or_else(|| part.get("url").and_then(Value::as_str));
              if let Some(url_str) = u {
                att_idx += 1;
                if let Some(att) = fetch_url_to_attachment(url_str, &format!("image_{att_idx}")).await {
                  attachments.push(att);
                }
              }
            }
            "image" => {
              // Anthropic image block: { type: "image", source: { type: "base64", media_type, data } }
              if let Some(src) = part.get("source") {
                if let Some(data) = src.get("data").and_then(Value::as_str) {
                  let mt = src
                    .get("media_type")
                    .and_then(Value::as_str)
                    .unwrap_or("image/png");
                  att_idx += 1;
                  if let Some(att) =
                    data_url_or_b64_to_attachment(data, &format!("image_{att_idx}.png"), mt)
                  {
                    attachments.push(att);
                  }
                }
              }
            }
            _ => {
              if let Some(t) = part.get("text").and_then(Value::as_str) {
                if !t.trim().is_empty() {
                  text_parts.push(t.to_string());
                }
              }
            }
          }
        }
      }
      _ => {}
    }

    let joined = text_parts.join("\n");
    if role == "system" || role == "developer" {
      if !joined.trim().is_empty() {
        system_parts.push(joined);
      }
    } else if !joined.trim().is_empty() {
      turns.push((role, joined));
    }
  }

  let mut out = String::new();
  if !system_parts.is_empty() {
    out.push_str("[System Instructions]\n");
    out.push_str(&system_parts.join("\n\n"));
    out.push_str("\n\n");
  }
  if turns.len() == 1 && turns[0].0 == "user" {
    out.push_str(&turns[0].1);
  } else {
    for (idx, (role, content)) in turns.iter().enumerate() {
      if idx > 0 {
        out.push_str("\n\n");
      }
      let label = match role.as_str() {
        "assistant" => "Assistant",
        "tool" => "Tool",
        _ => "User",
      };
      out.push_str(&format!("{label}: {content}"));
    }
  }
  if out.trim().is_empty() && !attachments.is_empty() {
    out = "请查看并处理我上传的附件。".to_string();
  }
  (out, attachments)
}

fn normalize_aspect_ratio_hint(size_or_ratio: Option<&str>) -> Option<String> {
  let raw = size_or_ratio?.trim();
  if raw.is_empty() {
    return None;
  }
  if raw.contains(':') {
    return Some(raw.to_string());
  }
  match raw.to_ascii_lowercase().as_str() {
    "1024x1024" | "512x512" | "square" => Some("1:1".to_string()),
    "1792x1024" | "1280x720" | "1920x1080" | "landscape" => Some("16:9".to_string()),
    "1024x1792" | "720x1280" | "1080x1920" | "portrait" => Some("9:16".to_string()),
    "1024x768" | "1365x1024" => Some("4:3".to_string()),
    "768x1024" | "1024x1365" => Some("3:4".to_string()),
    other => Some(other.to_string()),
  }
}

fn build_muse_image_prompt(
  prompt: &str,
  aspect_or_size: Option<&str>,
  is_edit: bool,
  n: usize,
) -> String {
  let mut specs: Vec<String> = Vec::new();
  if let Some(ar) = normalize_aspect_ratio_hint(aspect_or_size) {
    specs.push(format!("画幅比例 {ar}"));
  }
  if n > 1 {
    specs.push(format!("生成 {} 张图片", n.min(4)));
  }
  let action = if is_edit {
    "请根据上传的参考图直接编辑生成图片并输出成图文件"
  } else {
    "请直接生成图片并输出成图文件"
  };
  if specs.is_empty() {
    format!("{action}，不要只回复文字描述：\n\n{}", prompt.trim())
  } else {
    format!(
      "{action}（{}），不要只回复文字描述：\n\n{}",
      specs.join("，"),
      prompt.trim()
    )
  }
}

fn build_muse_video_prompt(
  prompt: &str,
  aspect_or_size: Option<&str>,
  seconds: Option<u64>,
  mode: Option<&str>,
  has_attachments: bool,
) -> String {
  let mut specs: Vec<String> = Vec::new();
  if let Some(ar) = normalize_aspect_ratio_hint(aspect_or_size) {
    specs.push(format!("画幅 {ar}"));
  }
  if let Some(sec) = seconds {
    let clamped = sec.clamp(4, 30);
    specs.push(format!("时长 {clamped} 秒"));
  }
  let mode_low = mode.unwrap_or("").trim().to_ascii_lowercase();
  let action = match mode_low.as_str() {
    "edit" => "请对上传的视频/参考素材进行编辑并直接输出 MP4 视频成片",
    "extend" => "请延续/续写上传的视频素材并直接输出 MP4 视频成片",
    _ if has_attachments => "请结合上传的参考素材（可对应 @Image1 / @Video1 / @Audio1）生成视频并直接输出 MP4 成片",
    _ => "请直接生成视频并输出 MP4 视频成片",
  };
  if specs.is_empty() {
    format!("{action}，不要只给脚本文字：\n\n{}", prompt.trim())
  } else {
    format!(
      "{action}（{}），不要只给脚本文字：\n\n{}",
      specs.join("，"),
      prompt.trim()
    )
  }
}

#[derive(Debug, Default)]
struct ParsedMultipart {
  fields: HashMap<String, String>,
  files: Vec<(String, DirectUploadAttachment)>,
}

fn parse_multipart_form_data(content_type: &str, body: &[u8]) -> Option<ParsedMultipart> {
  let boundary = content_type
    .split(';')
    .find_map(|p| {
      let t = p.trim();
      t.strip_prefix("boundary=")
        .or_else(|| t.strip_prefix("BOUNDARY="))
        .map(|v| v.trim_matches('"').to_string())
    })?;
  let delim = format!("--{boundary}").into_bytes();
  let mut out = ParsedMultipart::default();
  let mut pos = 0usize;

  while let Some(idx) = find_subslice(&body[pos..], &delim) {
    let start = pos + idx + delim.len();
    if start + 2 <= body.len() && &body[start..start + 2] == b"--" {
      break;
    }
    let part_start = if start + 2 <= body.len() && &body[start..start + 2] == b"\r\n" {
      start + 2
    } else if start + 1 <= body.len() && body[start] == b'\n' {
      start + 1
    } else {
      start
    };
    let Some(next_idx) = find_subslice(&body[part_start..], &delim) else {
      break;
    };
    let mut part_end = part_start + next_idx;
    if part_end >= 2 && &body[part_end - 2..part_end] == b"\r\n" {
      part_end -= 2;
    } else if part_end >= 1 && body[part_end - 1] == b'\n' {
      part_end -= 1;
    }
    let part = &body[part_start..part_end];
    if let Some(hdr_end) = find_subslice(part, b"\r\n\r\n") {
      let hdr_str = String::from_utf8_lossy(&part[..hdr_end]);
      let payload = &part[hdr_end + 4..];
      let mut name = String::new();
      let mut filename: Option<String> = None;
      let mut part_mime = "application/octet-stream".to_string();
      for line in hdr_str.lines() {
        let low = line.to_ascii_lowercase();
        if low.starts_with("content-disposition:") {
          for seg in line.split(';') {
            let s = seg.trim();
            if let Some(v) = s.strip_prefix("name=") {
              name = v.trim_matches('"').to_string();
            } else if let Some(v) = s.strip_prefix("filename=") {
              filename = Some(v.trim_matches('"').to_string());
            }
          }
        } else if low.starts_with("content-type:") {
          if let Some((_, v)) = line.split_once(':') {
            part_mime = v.trim().to_string();
          }
        }
      }
      if let Some(fname) = filename {
        if !payload.is_empty() {
          out.files.push((
            name,
            DirectUploadAttachment {
              name: if fname.is_empty() {
                "upload.bin".to_string()
              } else {
                fname
              },
              mime_type: part_mime,
              size: payload.len(),
              data_base64: base64::engine::general_purpose::STANDARD.encode(payload),
              local_path: None,
              extracted_text: None,
            },
          ));
        }
      } else if !name.is_empty() {
        out
          .fields
          .insert(name, String::from_utf8_lossy(payload).trim().to_string());
      }
    }
    pos = part_start + next_idx;
  }
  Some(out)
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
  if needle.is_empty() || needle.len() > haystack.len() {
    return None;
  }
  haystack.windows(needle.len()).position(|w| w == needle)
}

fn parse_query_params(raw_target: &str) -> (String, HashMap<String, String>) {
  let mut params = HashMap::new();
  let (path, qs) = match raw_target.split_once('?') {
    Some((p, q)) => (p.to_string(), q),
    None => (raw_target.to_string(), ""),
  };
  for pair in qs.split('&') {
    if let Some((k, v)) = pair.split_once('=') {
      params.insert(k.trim().to_string(), v.trim().to_string());
    }
  }
  (path, params)
}

fn verify_gateway_auth(
  expected_key: &str,
  headers: &HashMap<String, String>,
  query: &HashMap<String, String>,
) -> bool {
  let expected = expected_key.trim();
  if expected.is_empty() {
    return true;
  }
  if let Some(auth) = headers.get("authorization") {
    let token = auth
      .strip_prefix("Bearer ")
      .or_else(|| auth.strip_prefix("bearer "))
      .unwrap_or(auth)
      .trim();
    if token == expected {
      return true;
    }
  }
  if let Some(k) = headers.get("x-api-key") {
    if k.trim() == expected {
      return true;
    }
  }
  if let Some(k) = query.get("key").or_else(|| query.get("api_key")) {
    if k.trim() == expected {
      return true;
    }
  }
  false
}

// ============================================================================
// Desktop HTTP Server Implementation
// ============================================================================

#[cfg(desktop)]
async fn read_gateway_http_request(
  stream: &mut TcpStream,
) -> Result<(String, String, HashMap<String, String>, Vec<u8>), String> {
  let mut buf = Vec::with_capacity(8192);
  let mut tmp = [0u8; 4096];
  let header_end = loop {
    if buf.len() > 262_144 {
      return Err("HTTP 请求头过大".to_string());
    }
    let n = tokio::time::timeout(Duration::from_secs(15), stream.read(&mut tmp))
      .await
      .map_err(|_| "读取 HTTP 请求超时".to_string())?
      .map_err(|e| e.to_string())?;
    if n == 0 {
      return Err("连接已关闭".to_string());
    }
    buf.extend_from_slice(&tmp[..n]);
    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
      break pos;
    }
  };

  let head_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
  let mut lines = head_str.lines();
  let req_line = lines.next().unwrap_or("");
  let mut parts = req_line.split_whitespace();
  let method = parts.next().unwrap_or("GET").to_ascii_uppercase();
  let target = parts.next().unwrap_or("/").to_string();

  let mut headers = HashMap::new();
  for line in lines {
    if let Some((k, v)) = line.split_once(':') {
      headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
    }
  }

  let is_chunked = headers
    .get("transfer-encoding")
    .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"));

  let body_start = header_end + 4;
  if is_chunked {
    let mut raw = buf[body_start..].to_vec();
    let mut decoded = Vec::new();
    let mut pos = 0usize;
    loop {
      while find_subslice(&raw[pos..], b"\r\n").is_none() {
        let n = tokio::time::timeout(Duration::from_secs(30), stream.read(&mut tmp))
          .await
          .map_err(|_| "读取 chunked 请求超时".to_string())?
          .map_err(|e| e.to_string())?;
        if n == 0 {
          break;
        }
        raw.extend_from_slice(&tmp[..n]);
        if raw.len() > MAX_GATEWAY_BODY_BYTES {
          return Err("请求体超过 32MB 限制".to_string());
        }
      }
      let Some(rel_crlf) = find_subslice(&raw[pos..], b"\r\n") else {
        break;
      };
      let size_line = String::from_utf8_lossy(&raw[pos..pos + rel_crlf]);
      let chunk_len = usize::from_str_radix(
        size_line.split(';').next().unwrap_or("0").trim(),
        16,
      )
      .unwrap_or(0);
      pos += rel_crlf + 2;
      if chunk_len == 0 {
        break;
      }
      while raw.len() < pos + chunk_len + 2 {
        let n = tokio::time::timeout(Duration::from_secs(30), stream.read(&mut tmp))
          .await
          .map_err(|_| "读取 chunked 数据超时".to_string())?
          .map_err(|e| e.to_string())?;
        if n == 0 {
          break;
        }
        raw.extend_from_slice(&tmp[..n]);
        if raw.len() > MAX_GATEWAY_BODY_BYTES {
          return Err("请求体超过 32MB 限制".to_string());
        }
      }
      let end = (pos + chunk_len).min(raw.len());
      decoded.extend_from_slice(&raw[pos..end]);
      pos = (end + 2).min(raw.len());
    }
    return Ok((method, target, headers, decoded));
  }

  let content_len: usize = headers
    .get("content-length")
    .and_then(|v| v.parse().ok())
    .unwrap_or(0);
  if content_len > MAX_GATEWAY_BODY_BYTES {
    return Err("请求体超过 32MB 限制".to_string());
  }
  let mut body = buf[body_start..].to_vec();
  while body.len() < content_len {
    let n = tokio::time::timeout(Duration::from_secs(30), stream.read(&mut tmp))
      .await
      .map_err(|_| "读取请求体超时".to_string())?
      .map_err(|e| e.to_string())?;
    if n == 0 {
      break;
    }
    body.extend_from_slice(&tmp[..n]);
  }
  body.truncate(content_len);
  Ok((method, target, headers, body))
}

#[cfg(desktop)]
fn cors_headers() -> &'static str {
  "Access-Control-Allow-Origin: *\r\nAccess-Control-Allow-Methods: GET, POST, OPTIONS\r\nAccess-Control-Allow-Headers: Authorization, Content-Type, X-API-Key, anthropic-version\r\n"
}

#[cfg(desktop)]
async fn write_json_response(
  stream: &mut TcpStream,
  status_code: u16,
  body: &Value,
) -> Result<(), std::io::Error> {
  let reason = match status_code {
    200 => "OK",
    400 => "Bad Request",
    401 => "Unauthorized",
    403 => "Forbidden",
    404 => "Not Found",
    405 => "Method Not Allowed",
    503 => "Service Unavailable",
    _ => "Internal Server Error",
  };
  let payload = serde_json::to_vec(body).unwrap_or_else(|_| b"{}".to_vec());
  let head = format!(
    "HTTP/1.1 {status_code} {reason}\r\n{}Content-Type: application/json; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
    cors_headers(),
    payload.len()
  );
  stream.write_all(head.as_bytes()).await?;
  stream.write_all(&payload).await?;
  stream.flush().await
}

#[cfg(desktop)]
async fn write_openai_error(
  stream: &mut TcpStream,
  status_code: u16,
  message: &str,
  err_type: &str,
) -> Result<(), std::io::Error> {
  write_json_response(
    stream,
    status_code,
    &json!({
      "error": {
        "message": message,
        "type": err_type,
        "code": status_code
      }
    }),
  )
  .await
}

#[cfg(desktop)]
async fn write_sse_headers(stream: &mut TcpStream) -> Result<(), std::io::Error> {
  let head = format!(
    "HTTP/1.1 200 OK\r\n{}Content-Type: text/event-stream; charset=utf-8\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n",
    cors_headers()
  );
  stream.write_all(head.as_bytes()).await?;
  stream.flush().await
}

#[cfg(desktop)]
async fn write_sse_data(stream: &mut TcpStream, data: &str) -> Result<(), std::io::Error> {
  stream.write_all(format!("data: {data}\n\n").as_bytes()).await?;
  stream.flush().await
}

#[cfg(desktop)]
async fn write_sse_event(
  stream: &mut TcpStream,
  event: &str,
  data: &str,
) -> Result<(), std::io::Error> {
  stream
    .write_all(format!("event: {event}\ndata: {data}\n\n").as_bytes())
    .await?;
  stream.flush().await
}

#[cfg(desktop)]
async fn write_binary_response(
  stream: &mut TcpStream,
  mime: &str,
  filename: &str,
  bytes: &[u8],
) -> Result<(), std::io::Error> {
  let safe_name: String = filename
    .chars()
    .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
    .collect();
  let disp = if safe_name.is_empty() {
    "inline".to_string()
  } else {
    format!("inline; filename=\"{safe_name}\"")
  };
  let head = format!(
    "HTTP/1.1 200 OK\r\n{}Content-Type: {mime}\r\nContent-Length: {}\r\nContent-Disposition: {disp}\r\nCache-Control: public, max-age=3600\r\nConnection: close\r\n\r\n",
    cors_headers(),
    bytes.len()
  );
  stream.write_all(head.as_bytes()).await?;
  stream.write_all(bytes).await?;
  stream.flush().await
}

#[cfg(desktop)]
async fn handle_gateway_connection(
  mut stream: TcpStream,
  app: AppHandle,
  mgr: Arc<SessionManager>,
  rt: Arc<LocalGatewayRuntime>,
) -> Result<(), String> {
  let (method, raw_target, headers, body) = read_gateway_http_request(&mut stream).await?;
  let (path, query) = parse_query_params(&raw_target);

  if method == "OPTIONS" {
    let head = format!("HTTP/1.1 204 No Content\r\n{}Content-Length: 0\r\nConnection: close\r\n\r\n", cors_headers());
    let _ = stream.write_all(head.as_bytes()).await;
    return Ok(());
  }

  let cfg = {
    let locked = mgr.inner.lock().await;
    locked.store.settings.local_gateway.clone()
  };

  if path == "/health" || path == "/" {
    let st = build_status(&cfg);
    let _ = write_json_response(
      &mut stream,
      200,
      &json!({
        "ok": true,
        "service": "diehao-local-gateway",
        "mediaEnabled": st.media_enabled,
        "activePools": st.active_pools,
        "totalRequests": st.total_requests
      }),
    )
    .await;
    return Ok(());
  }

  if !verify_gateway_auth(&cfg.api_key, &headers, &query) {
    let _ = write_openai_error(&mut stream, 401, "Invalid API key", "authentication_error").await;
    return Ok(());
  }

  rt.total_requests.fetch_add(1, Ordering::Relaxed);
  let host_hdr = headers
    .get("host")
    .cloned()
    .unwrap_or_else(|| format!("127.0.0.1:{}", cfg.port));
  let base_origin = format!("http://{host_hdr}");

  // GET /v1/models
  if method == "GET" && (path == "/v1/models" || path == "/models") {
    let created = now_epoch_secs();
    let mut data: Vec<Value> = Vec::new();
    let mut seen = HashSet::new();
    for p in cfg.pools.iter().filter(|p| p.enabled) {
      if seen.insert(p.model_alias.clone()) {
        data.push(json!({
          "id": p.model_alias,
          "object": "model",
          "created": created,
          "owned_by": "diehao-pool"
        }));
      }
    }
    let has_muse = {
      let locked = mgr.inner.lock().await;
      let mut muse_found = false;
      for acc in locked
        .store
        .accounts
        .iter()
        .filter(|a| a.auth_state == AuthState::Authenticated && is_supported_gateway_provider(&a.provider_id))
      {
        if acc.provider_id.is_muse() {
          muse_found = true;
        }
        let direct_id = format!("{}:{}", acc.provider_id.as_str(), acc.alias);
        if seen.insert(direct_id.clone()) {
          data.push(json!({
            "id": direct_id,
            "object": "model",
            "created": created,
            "owned_by": acc.provider_id.as_str()
          }));
        }
      }
      muse_found
    };
    if has_muse && cfg.media_enabled {
      for alias in ["muse-image", "muse-video"] {
        if seen.insert(alias.to_string()) {
          data.push(json!({
            "id": alias,
            "object": "model",
            "created": created,
            "owned_by": "muse-multimodal"
          }));
        }
      }
    }
    let _ = write_json_response(&mut stream, 200, &json!({ "object": "list", "data": data })).await;
    return Ok(());
  }

  // GET /v1/media/{id}
  if method == "GET" && path.starts_with("/v1/media/") {
    if !cfg.media_enabled {
      let _ = write_openai_error(&mut stream, 403, "Muse 多模态接口未开启", "permission_error").await;
      return Ok(());
    }
    let media_id = path.trim_start_matches("/v1/media/").trim_matches('/');
    let Some(item) = rt.get_media(media_id) else {
      let _ = write_openai_error(&mut stream, 404, "媒体文件不存在或已过期", "not_found").await;
      return Ok(());
    };
    match std::fs::read(&item.path) {
      Ok(bytes) => {
        let _ = write_binary_response(&mut stream, &item.mime_type, &item.filename, &bytes).await;
      }
      Err(_) => {
        let _ = write_openai_error(&mut stream, 404, "媒体缓存文件已清理", "not_found").await;
      }
    }
    return Ok(());
  }

  // GET /v1/videos/{id} and /v1/videos/{id}/content
  if method == "GET" && path.starts_with("/v1/videos/") {
    if !cfg.media_enabled {
      let _ = write_openai_error(&mut stream, 403, "Muse 多模态接口未开启", "permission_error").await;
      return Ok(());
    }
    let rest = path.trim_start_matches("/v1/videos/").trim_matches('/');
    if let Some(vid_id) = rest.strip_suffix("/content") {
      let Some(job) = rt.get_video_job(vid_id) else {
        let _ = write_openai_error(&mut stream, 404, "视频任务不存在", "not_found").await;
        return Ok(());
      };
      if let Some(mid) = job.get("media_id").and_then(Value::as_str) {
        if let Some(item) = rt.get_media(mid) {
          if let Ok(bytes) = std::fs::read(&item.path) {
            let _ = write_binary_response(&mut stream, &item.mime_type, &item.filename, &bytes).await;
            return Ok(());
          }
        }
      }
      let _ = write_openai_error(&mut stream, 404, "视频内容不可用", "not_found").await;
      return Ok(());
    }
    if let Some(job) = rt.get_video_job(rest) {
      let _ = write_json_response(&mut stream, 200, &job).await;
    } else {
      let _ = write_openai_error(&mut stream, 404, "视频任务不存在", "not_found").await;
    }
    return Ok(());
  }

  // POST /v1/chat/completions
  if method == "POST" && (path == "/v1/chat/completions" || path == "/chat/completions") {
    let req_json: Value = match serde_json::from_slice(&body) {
      Ok(v) => v,
      Err(err) => {
        let _ = write_openai_error(&mut stream, 400, &format!("JSON 解析失败: {err}"), "invalid_request_error").await;
        return Ok(());
      }
    };
    let model = req_json
      .get("model")
      .and_then(Value::as_str)
      .unwrap_or("default")
      .to_string();
    let stream_mode = req_json
      .get("stream")
      .and_then(Value::as_bool)
      .unwrap_or(false);
    let messages = req_json
      .get("messages")
      .and_then(Value::as_array)
      .cloned()
      .unwrap_or_default();
    if messages.is_empty() {
      let _ = write_openai_error(&mut stream, 400, "缺少 messages 参数", "invalid_request_error").await;
      return Ok(());
    }
    let pool = match resolve_pool_for_model(&mgr, &cfg, &model, false).await {
      Ok(p) => p,
      Err(err) => {
        let _ = write_openai_error(&mut stream, 404, &err, "invalid_request_error").await;
        return Ok(());
      }
    };
    let (prompt, attachments) = extract_chat_prompt_and_attachments(&messages, None).await;
    let completion_id = format!("chatcmpl-{}", &Uuid::new_v4().simple().to_string()[..20]);
    let created = now_epoch_secs();

    if stream_mode {
      if write_sse_headers(&mut stream).await.is_err() {
        return Ok(());
      }
      let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
      let app_bg = app.clone();
      let mgr_bg = Arc::clone(&mgr);
      let cfg_bg = cfg.clone();
      let pool_bg = pool.clone();
      let prompt_bg = prompt.clone();
      let atts_bg = attachments.clone();
      let mut task = tokio::spawn(async move {
        dispatch_pool_request(&app_bg, &mgr_bg, &cfg_bg, &pool_bg, &prompt_bg, &atts_bg, false, false, Some(tx)).await
      });

      let mut streamed_len = 0usize;
      let mut sent_role = false;
      loop {
        tokio::select! {
          maybe_snap = rx.recv() => {
            if let Some(full_text) = maybe_snap {
              if full_text.len() > streamed_len && full_text.is_char_boundary(streamed_len) {
                let delta = &full_text[streamed_len..];
                if !delta.is_empty() {
                  let delta_obj = if !sent_role {
                    sent_role = true;
                    json!({ "role": "assistant", "content": delta })
                  } else {
                    json!({ "content": delta })
                  };
                  let chunk = json!({
                    "id": completion_id,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": model,
                    "choices": [{ "index": 0, "delta": delta_obj, "finish_reason": null }]
                  });
                  if write_sse_data(&mut stream, &chunk.to_string()).await.is_err() {
                    task.abort();
                    return Ok(());
                  }
                  streamed_len = full_text.len();
                }
              }
            }
          }
          res = &mut task => {
            match res {
              Ok(Ok((candidate, reply))) => {
                let mut final_text = reply.text.clone();
                if cfg.media_enabled && !reply.media.is_empty() {
                  let items = materialize_reply_media(&app, &mgr, &candidate, &reply.media, &base_origin, &cfg.api_key, false).await;
                  for m in items {
                    if m.kind == "image" {
                      final_text.push_str(&format!("\n\n![{}]({})", m.filename, m.url));
                    } else {
                      final_text.push_str(&format!("\n\n[{}]({})", m.filename, m.url));
                    }
                  }
                }
                let remaining = if final_text.len() > streamed_len && final_text.is_char_boundary(streamed_len) {
                  &final_text[streamed_len..]
                } else if streamed_len == 0 {
                  final_text.as_str()
                } else {
                  ""
                };
                if !remaining.is_empty() {
                  let delta_obj = if !sent_role {
                    json!({ "role": "assistant", "content": remaining })
                  } else {
                    json!({ "content": remaining })
                  };
                  let chunk = json!({
                    "id": completion_id,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": model,
                    "choices": [{ "index": 0, "delta": delta_obj, "finish_reason": null }]
                  });
                  let _ = write_sse_data(&mut stream, &chunk.to_string()).await;
                }
                let stop_chunk = json!({
                  "id": completion_id,
                  "object": "chat.completion.chunk",
                  "created": created,
                  "model": model,
                  "choices": [{ "index": 0, "delta": {}, "finish_reason": "stop" }]
                });
                let _ = write_sse_data(&mut stream, &stop_chunk.to_string()).await;
                let _ = write_sse_data(&mut stream, "[DONE]").await;
              }
              Ok(Err((_, err))) => {
                let err_chunk = json!({
                  "error": { "message": err, "type": "server_error" }
                });
                let _ = write_sse_data(&mut stream, &err_chunk.to_string()).await;
                let _ = write_sse_data(&mut stream, "[DONE]").await;
              }
              Err(err) => {
                let err_chunk = json!({
                  "error": { "message": format!("任务执行异常: {err}"), "type": "server_error" }
                });
                let _ = write_sse_data(&mut stream, &err_chunk.to_string()).await;
                let _ = write_sse_data(&mut stream, "[DONE]").await;
              }
            }
            break;
          }
        }
      }
      return Ok(());
    }

    match dispatch_pool_request(&app, &mgr, &cfg, &pool, &prompt, &attachments, false, false, None).await {
      Ok((candidate, reply)) => {
        let mut final_text = reply.text;
        let mut media_json = Vec::new();
        if cfg.media_enabled && !reply.media.is_empty() {
          let items = materialize_reply_media(&app, &mgr, &candidate, &reply.media, &base_origin, &cfg.api_key, false).await;
          for m in items {
            if m.kind == "image" {
              final_text.push_str(&format!("\n\n![{}]({})", m.filename, m.url));
            } else {
              final_text.push_str(&format!("\n\n[{}]({})", m.filename, m.url));
            }
            media_json.push(json!({
              "id": m.id,
              "kind": m.kind,
              "mime_type": m.mime_type,
              "url": m.url,
            }));
          }
        }
        let mut resp = json!({
          "id": completion_id,
          "object": "chat.completion",
          "created": created,
          "model": model,
          "choices": [{
            "index": 0,
            "message": { "role": "assistant", "content": final_text },
            "finish_reason": "stop"
          }],
          "usage": { "prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0 }
        });
        if !media_json.is_empty() {
          resp["media"] = Value::Array(media_json);
        }
        let _ = write_json_response(&mut stream, 200, &resp).await;
      }
      Err((code, err)) => {
        let _ = write_openai_error(&mut stream, code, &err, "server_error").await;
      }
    }
    return Ok(());
  }

  // POST /v1/responses (OpenAI Responses API compatible)
  if method == "POST" && path == "/v1/responses" {
    let req_json: Value = match serde_json::from_slice(&body) {
      Ok(v) => v,
      Err(err) => {
        let _ = write_openai_error(&mut stream, 400, &format!("JSON 解析失败: {err}"), "invalid_request_error").await;
        return Ok(());
      }
    };
    let model = req_json
      .get("model")
      .and_then(Value::as_str)
      .unwrap_or("default")
      .to_string();
    let stream_mode = req_json.get("stream").and_then(Value::as_bool).unwrap_or(false);
    let instructions = req_json.get("instructions").and_then(Value::as_str);
    let msgs: Vec<Value> = match req_json.get("input") {
      Some(Value::String(s)) => vec![json!({ "role": "user", "content": s })],
      Some(Value::Array(arr)) => arr.clone(),
      _ => Vec::new(),
    };
    if msgs.is_empty() {
      let _ = write_openai_error(&mut stream, 400, "缺少 input 参数", "invalid_request_error").await;
      return Ok(());
    }
    let pool = match resolve_pool_for_model(&mgr, &cfg, &model, false).await {
      Ok(p) => p,
      Err(err) => {
        let _ = write_openai_error(&mut stream, 404, &err, "invalid_request_error").await;
        return Ok(());
      }
    };
    let (prompt, attachments) = extract_chat_prompt_and_attachments(&msgs, instructions).await;
    let resp_id = format!("resp_{}", &Uuid::new_v4().simple().to_string()[..20]);
    let created = now_epoch_secs();

    match dispatch_pool_request(&app, &mgr, &cfg, &pool, &prompt, &attachments, false, false, None).await {
      Ok((candidate, reply)) => {
        let mut final_text = reply.text;
        if cfg.media_enabled && !reply.media.is_empty() {
          let items = materialize_reply_media(&app, &mgr, &candidate, &reply.media, &base_origin, &cfg.api_key, false).await;
          for m in items {
            final_text.push_str(&format!("\n\n[{}]({})", m.filename, m.url));
          }
        }
        let resp_obj = json!({
          "id": resp_id,
          "object": "response",
          "created_at": created,
          "status": "completed",
          "model": model,
          "output_text": final_text,
          "output": [{
            "id": format!("msg_{}", &Uuid::new_v4().simple().to_string()[..12]),
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [{ "type": "output_text", "text": final_text, "annotations": [] }]
          }]
        });
        if stream_mode {
          if write_sse_headers(&mut stream).await.is_ok() {
            let _ = write_sse_event(
              &mut stream,
              "response.output_text.delta",
              &json!({ "type": "response.output_text.delta", "delta": final_text }).to_string(),
            )
            .await;
            let _ = write_sse_event(
              &mut stream,
              "response.completed",
              &json!({ "type": "response.completed", "response": resp_obj }).to_string(),
            )
            .await;
          }
        } else {
          let _ = write_json_response(&mut stream, 200, &resp_obj).await;
        }
      }
      Err((code, err)) => {
        let _ = write_openai_error(&mut stream, code, &err, "server_error").await;
      }
    }
    return Ok(());
  }

  // POST /v1/messages (Anthropic Messages API compatible)
  if method == "POST" && path == "/v1/messages" {
    let req_json: Value = match serde_json::from_slice(&body) {
      Ok(v) => v,
      Err(err) => {
        let _ = write_openai_error(&mut stream, 400, &format!("JSON 解析失败: {err}"), "invalid_request_error").await;
        return Ok(());
      }
    };
    let model = req_json
      .get("model")
      .and_then(Value::as_str)
      .unwrap_or("default")
      .to_string();
    let stream_mode = req_json.get("stream").and_then(Value::as_bool).unwrap_or(false);
    let sys_str: Option<String> = match req_json.get("system") {
      Some(Value::String(s)) => Some(s.clone()),
      Some(Value::Array(arr)) => {
        let joined: Vec<&str> = arr
          .iter()
          .filter_map(|v| v.get("text").and_then(Value::as_str))
          .collect();
        if joined.is_empty() { None } else { Some(joined.join("\n")) }
      }
      _ => None,
    };
    let messages = req_json
      .get("messages")
      .and_then(Value::as_array)
      .cloned()
      .unwrap_or_default();
    if messages.is_empty() {
      let _ = write_openai_error(&mut stream, 400, "缺少 messages 参数", "invalid_request_error").await;
      return Ok(());
    }
    let pool = match resolve_pool_for_model(&mgr, &cfg, &model, false).await {
      Ok(p) => p,
      Err(err) => {
        let _ = write_openai_error(&mut stream, 404, &err, "invalid_request_error").await;
        return Ok(());
      }
    };
    let (prompt, attachments) = extract_chat_prompt_and_attachments(&messages, sys_str.as_deref()).await;
    let msg_id = format!("msg_{}", &Uuid::new_v4().simple().to_string()[..20]);

    match dispatch_pool_request(&app, &mgr, &cfg, &pool, &prompt, &attachments, false, false, None).await {
      Ok((candidate, reply)) => {
        let mut final_text = reply.text;
        if cfg.media_enabled && !reply.media.is_empty() {
          let items = materialize_reply_media(&app, &mgr, &candidate, &reply.media, &base_origin, &cfg.api_key, false).await;
          for m in items {
            final_text.push_str(&format!("\n\n[{}]({})", m.filename, m.url));
          }
        }
        if stream_mode {
          if write_sse_headers(&mut stream).await.is_ok() {
            let _ = write_sse_event(
              &mut stream,
              "message_start",
              &json!({
                "type": "message_start",
                "message": { "id": msg_id, "type": "message", "role": "assistant", "content": [], "model": model, "usage": { "input_tokens": 0, "output_tokens": 0 } }
              })
              .to_string(),
            )
            .await;
            let _ = write_sse_event(
              &mut stream,
              "content_block_start",
              &json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "text", "text": "" } }).to_string(),
            )
            .await;
            let _ = write_sse_event(
              &mut stream,
              "content_block_delta",
              &json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "text_delta", "text": final_text } }).to_string(),
            )
            .await;
            let _ = write_sse_event(
              &mut stream,
              "content_block_stop",
              &json!({ "type": "content_block_stop", "index": 0 }).to_string(),
            )
            .await;
            let _ = write_sse_event(
              &mut stream,
              "message_delta",
              &json!({ "type": "message_delta", "delta": { "stop_reason": "end_turn" }, "usage": { "output_tokens": 0 } }).to_string(),
            )
            .await;
            let _ = write_sse_event(&mut stream, "message_stop", &json!({ "type": "message_stop" }).to_string()).await;
          }
        } else {
          let _ = write_json_response(
            &mut stream,
            200,
            &json!({
              "id": msg_id,
              "type": "message",
              "role": "assistant",
              "model": model,
              "content": [{ "type": "text", "text": final_text }],
              "stop_reason": "end_turn",
              "usage": { "input_tokens": 0, "output_tokens": 0 }
            }),
          )
          .await;
        }
      }
      Err((code, err)) => {
        let _ = write_openai_error(&mut stream, code, &err, "server_error").await;
      }
    }
    return Ok(());
  }

  // POST /v1/images/generations & /v1/images/edits (Muse Multimodal)
  if method == "POST"
    && (path == "/v1/images/generations" || path == "/v1/images/edits" || path == "/v1/images/variations")
  {
    if !cfg.media_enabled {
      let _ = write_openai_error(
        &mut stream,
        403,
        "Muse 多模态接口未开启（请在 设置 → API 网关 中勾选「开放 Muse 多模态接口」）",
        "permission_error",
      )
      .await;
      return Ok(());
    }
    let is_edit = path != "/v1/images/generations";
    let ct = headers.get("content-type").cloned().unwrap_or_default();
    let mut model = "muse-image".to_string();
    let mut prompt = String::new();
    let mut size_or_ratio: Option<String> = None;
    let mut response_format = "url".to_string();
    let mut n = 1usize;
    let mut attachments: Vec<DirectUploadAttachment> = Vec::new();

    if ct.to_ascii_lowercase().starts_with("multipart/form-data") {
      let Some(mp) = parse_multipart_form_data(&ct, &body) else {
        let _ = write_openai_error(&mut stream, 400, "multipart/form-data 解析失败", "invalid_request_error").await;
        return Ok(());
      };
      if let Some(m) = mp.fields.get("model") {
        if !m.is_empty() { model = m.clone(); }
      }
      if let Some(p) = mp.fields.get("prompt") { prompt = p.clone(); }
      size_or_ratio = mp.fields.get("aspect_ratio").or_else(|| mp.fields.get("size")).cloned();
      if let Some(rf) = mp.fields.get("response_format") { response_format = rf.clone(); }
      if let Some(nv) = mp.fields.get("n").and_then(|s| s.parse::<usize>().ok()) { n = nv.clamp(1, 4); }
      for (_, att) in mp.files {
        attachments.push(att);
      }
    } else {
      let req_json: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(err) => {
          let _ = write_openai_error(&mut stream, 400, &format!("JSON 解析失败: {err}"), "invalid_request_error").await;
          return Ok(());
        }
      };
      if let Some(m) = req_json.get("model").and_then(Value::as_str) {
        if !m.trim().is_empty() { model = m.trim().to_string(); }
      }
      prompt = req_json.get("prompt").and_then(Value::as_str).unwrap_or("").to_string();
      size_or_ratio = req_json
        .get("aspect_ratio")
        .or_else(|| req_json.get("size"))
        .and_then(Value::as_str)
        .map(ToString::to_string);
      if let Some(rf) = req_json.get("response_format").and_then(Value::as_str) {
        response_format = rf.to_string();
      }
      if let Some(nv) = req_json.get("n").and_then(Value::as_u64) {
        n = (nv as usize).clamp(1, 4);
      }
      if let Some(img) = req_json.get("image").or_else(|| req_json.get("image_url")).and_then(Value::as_str) {
        if let Some(att) = fetch_url_to_attachment(img, "image_1").await {
          attachments.push(att);
        }
      }
      if let Some(arr) = req_json.get("images").or_else(|| req_json.get("reference_images")).and_then(Value::as_array) {
        for (i, v) in arr.iter().enumerate() {
          if let Some(u) = v.as_str() {
            if let Some(att) = fetch_url_to_attachment(u, &format!("image_{}", i + 1)).await {
              attachments.push(att);
            }
          }
        }
      }
    }

    if prompt.trim().is_empty() && attachments.is_empty() {
      let _ = write_openai_error(&mut stream, 400, "缺少 prompt 参数", "invalid_request_error").await;
      return Ok(());
    }
    let pool = match resolve_pool_for_model(&mgr, &cfg, &model, true).await {
      Ok(p) => p,
      Err(err) => {
        let _ = write_openai_error(&mut stream, 404, &err, "invalid_request_error").await;
        return Ok(());
      }
    };
    let final_prompt = build_muse_image_prompt(&prompt, size_or_ratio.as_deref(), is_edit || !attachments.is_empty(), n);
    let want_b64 = response_format.eq_ignore_ascii_case("b64_json");

    match dispatch_pool_request(&app, &mgr, &cfg, &pool, &final_prompt, &attachments, true, false, None).await {
      Ok((candidate, reply)) => {
        let img_items: Vec<GroupMediaAttachment> = reply
          .media
          .into_iter()
          .filter(|m| m.kind == "image" || m.mime_type.as_deref().is_some_and(|mt| mt.starts_with("image/")))
          .collect();
        let cached = materialize_reply_media(&app, &mgr, &candidate, &img_items, &base_origin, &cfg.api_key, want_b64).await;
        if cached.is_empty() {
          let _ = write_openai_error(
            &mut stream,
            502,
            &format!("Muse 未返回图片文件，回复内容: {}", reply.text.chars().take(300).collect::<String>()),
            "server_error",
          )
          .await;
          return Ok(());
        }
        let data: Vec<Value> = cached
          .into_iter()
          .map(|m| {
            let mut obj = json!({
              "url": m.url,
              "mime_type": m.mime_type,
              "revised_prompt": prompt,
            });
            if let Some(b64) = m.b64_data {
              obj["b64_json"] = Value::String(b64);
            }
            obj
          })
          .collect();
        let _ = write_json_response(
          &mut stream,
          200,
          &json!({
            "created": now_epoch_secs(),
            "data": data,
            "text": reply.text
          }),
        )
        .await;
      }
      Err((code, err)) => {
        let _ = write_openai_error(&mut stream, code, &err, "server_error").await;
      }
    }
    return Ok(());
  }

  // POST /v1/videos & /v1/videos/generations (Muse Video Reverse Proxy!)
  if method == "POST" && (path == "/v1/videos" || path == "/v1/videos/generations") {
    if !cfg.media_enabled {
      let _ = write_openai_error(
        &mut stream,
        403,
        "Muse 多模态接口未开启（请在 设置 → API 网关 中勾选「开放 Muse 多模态接口」）",
        "permission_error",
      )
      .await;
      return Ok(());
    }
    let ct = headers.get("content-type").cloned().unwrap_or_default();
    let mut model = "muse-video".to_string();
    let mut prompt = String::new();
    let mut size_or_ratio: Option<String> = None;
    let mut seconds: Option<u64> = None;
    let mut mode: Option<String> = None;
    let mut attachments: Vec<DirectUploadAttachment> = Vec::new();

    if ct.to_ascii_lowercase().starts_with("multipart/form-data") {
      let Some(mp) = parse_multipart_form_data(&ct, &body) else {
        let _ = write_openai_error(&mut stream, 400, "multipart/form-data 解析失败", "invalid_request_error").await;
        return Ok(());
      };
      if let Some(m) = mp.fields.get("model") {
        if !m.is_empty() { model = m.clone(); }
      }
      if let Some(p) = mp.fields.get("prompt") { prompt = p.clone(); }
      size_or_ratio = mp.fields.get("aspect_ratio").or_else(|| mp.fields.get("size")).cloned();
      seconds = mp
        .fields
        .get("seconds")
        .or_else(|| mp.fields.get("duration"))
        .and_then(|s| s.trim_end_matches('s').parse::<u64>().ok());
      mode = mp.fields.get("mode").or_else(|| mp.fields.get("action")).cloned();
      for (_, att) in mp.files {
        attachments.push(att);
      }
    } else {
      let req_json: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(err) => {
          let _ = write_openai_error(&mut stream, 400, &format!("JSON 解析失败: {err}"), "invalid_request_error").await;
          return Ok(());
        }
      };
      if let Some(m) = req_json.get("model").and_then(Value::as_str) {
        if !m.trim().is_empty() { model = m.trim().to_string(); }
      }
      prompt = req_json.get("prompt").and_then(Value::as_str).unwrap_or("").to_string();
      size_or_ratio = req_json
        .get("aspect_ratio")
        .or_else(|| req_json.get("size"))
        .and_then(Value::as_str)
        .map(ToString::to_string);
      seconds = req_json
        .get("seconds")
        .or_else(|| req_json.get("duration"))
        .and_then(|v| {
          v.as_u64()
            .or_else(|| v.as_str().and_then(|s| s.trim_end_matches('s').parse::<u64>().ok()))
        });
      mode = req_json
        .get("mode")
        .or_else(|| req_json.get("action"))
        .and_then(Value::as_str)
        .map(ToString::to_string);

      for (field, prefix) in [
        ("image", "image_1"),
        ("image_url", "image_1"),
        ("input_reference", "ref_1"),
        ("video", "video_1"),
        ("video_url", "video_1"),
        ("audio", "audio_1"),
        ("audio_url", "audio_1"),
      ] {
        if let Some(u) = req_json.get(field).and_then(Value::as_str) {
          if let Some(att) = fetch_url_to_attachment(u, prefix).await {
            attachments.push(att);
          }
        }
      }
      for arr_field in ["images", "reference_images", "references", "media"] {
        if let Some(arr) = req_json.get(arr_field).and_then(Value::as_array) {
          for (i, v) in arr.iter().enumerate() {
            let u = v.as_str().or_else(|| v.get("url").and_then(Value::as_str));
            if let Some(url_str) = u {
              if let Some(att) = fetch_url_to_attachment(url_str, &format!("ref_{}", i + 1)).await {
                attachments.push(att);
              }
            }
          }
        }
      }
    }

    if prompt.trim().is_empty() && attachments.is_empty() {
      let _ = write_openai_error(&mut stream, 400, "缺少 prompt 参数", "invalid_request_error").await;
      return Ok(());
    }
    let pool = match resolve_pool_for_model(&mgr, &cfg, &model, true).await {
      Ok(p) => p,
      Err(err) => {
        let _ = write_openai_error(&mut stream, 404, &err, "invalid_request_error").await;
        return Ok(());
      }
    };
    let final_prompt = build_muse_video_prompt(
      &prompt,
      size_or_ratio.as_deref(),
      seconds,
      mode.as_deref(),
      !attachments.is_empty(),
    );

    match dispatch_pool_request(&app, &mgr, &cfg, &pool, &final_prompt, &attachments, true, true, None).await {
      Ok((candidate, reply)) => {
        let vid_items: Vec<GroupMediaAttachment> = reply
          .media
          .into_iter()
          .filter(|m| m.kind == "video" || m.mime_type.as_deref().is_some_and(|mt| mt.starts_with("video/")))
          .collect();
        let cached = materialize_reply_media(&app, &mgr, &candidate, &vid_items, &base_origin, &cfg.api_key, false).await;
        if cached.is_empty() {
          let _ = write_openai_error(
            &mut stream,
            502,
            &format!("Muse 未返回视频文件，回复内容: {}", reply.text.chars().take(300).collect::<String>()),
            "server_error",
          )
          .await;
          return Ok(());
        }
        let job_id = format!("vid_{}", &Uuid::new_v4().simple().to_string()[..20]);
        let primary = &cached[0];
        let data: Vec<Value> = cached
          .iter()
          .map(|m| {
            json!({
              "id": m.id,
              "url": m.url,
              "mime_type": m.mime_type,
              "kind": m.kind
            })
          })
          .collect();
        let job_obj = json!({
          "id": job_id,
          "object": "video",
          "status": "completed",
          "model": model,
          "account": candidate.alias,
          "created_at": now_epoch_secs(),
          "seconds": seconds.map(|s| s.clamp(4, 30)),
          "size": normalize_aspect_ratio_hint(size_or_ratio.as_deref()),
          "media_id": primary.id,
          "url": primary.url,
          "media_url": primary.url,
          "content_url": format!("{base_origin}/v1/videos/{job_id}/content{}", if cfg.api_key.is_empty() { String::new() } else { format!("?key={}", cfg.api_key) }),
          "data": data,
          "text": reply.text
        });
        rt.store_video_job(job_id, job_obj.clone());
        let _ = write_json_response(&mut stream, 200, &job_obj).await;
      }
      Err((code, err)) => {
        let _ = write_openai_error(&mut stream, code, &err, "server_error").await;
      }
    }
    return Ok(());
  }

  let _ = write_openai_error(
    &mut stream,
    404,
    &format!("未知的网关接口: {method} {path}"),
    "not_found",
  )
  .await;
  Ok(())
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn parse_account_key_spec_supports_double_and_single_colon() {
    let k1 = parse_account_key_spec("muse::11111111-1111-4111-8111-111111111111").unwrap();
    assert!(k1.provider_id.is_muse());
    assert_eq!(k1.uuid, "11111111-1111-4111-8111-111111111111");

    let k2 = parse_account_key_spec("cue:abc-123").unwrap();
    assert!(k2.provider_id.is_cue());
    assert_eq!(k2.uuid, "abc-123");

    assert!(parse_account_key_spec("invalid").is_none());
  }

  #[test]
  fn verify_gateway_auth_checks_bearer_x_api_key_and_query() {
    let mut headers = HashMap::new();
    let mut query = HashMap::new();
    assert!(!verify_gateway_auth("sk-dh-secret", &headers, &query));

    headers.insert("authorization".to_string(), "Bearer sk-dh-secret".to_string());
    assert!(verify_gateway_auth("sk-dh-secret", &headers, &query));

    headers.clear();
    headers.insert("x-api-key".to_string(), "sk-dh-secret".to_string());
    assert!(verify_gateway_auth("sk-dh-secret", &headers, &query));

    headers.clear();
    query.insert("key".to_string(), "sk-dh-secret".to_string());
    assert!(verify_gateway_auth("sk-dh-secret", &headers, &query));
  }

  #[test]
  fn build_muse_video_and_image_prompts_clamp_duration_and_normalize_ratio() {
    let vp = build_muse_video_prompt("一只橘猫在海边冲浪", Some("1280x720"), Some(45), Some("extend"), true);
    assert!(vp.contains("16:9"));
    assert!(vp.contains("30 秒"));
    assert!(vp.contains("延续"));

    let vp_min = build_muse_video_prompt("测试", Some("9:16"), Some(1), None, false);
    assert!(vp_min.contains("9:16"));
    assert!(vp_min.contains("4 秒"));

    let ip = build_muse_image_prompt("赛博朋克夜景", Some("1024x1792"), false, 2);
    assert!(ip.contains("9:16"));
    assert!(ip.contains("2 张"));
  }

  #[test]
  fn parse_multipart_form_data_extracts_fields_and_binary_file() {
    let ct = "multipart/form-data; boundary=----TestBoundary";
    let raw = concat!(
      "------TestBoundary\r\n",
      "Content-Disposition: form-data; name=\"prompt\"\r\n\r\n",
      "cyberpunk city\r\n",
      "------TestBoundary\r\n",
      "Content-Disposition: form-data; name=\"seconds\"\r\n\r\n",
      "10\r\n",
      "------TestBoundary\r\n",
      "Content-Disposition: form-data; name=\"image\"; filename=\"ref.png\"\r\n",
      "Content-Type: image/png\r\n\r\n",
      "PNGDATA\r\n",
      "------TestBoundary--\r\n"
    );
    let parsed = parse_multipart_form_data(ct, raw.as_bytes()).unwrap();
    assert_eq!(parsed.fields.get("prompt").map(String::as_str), Some("cyberpunk city"));
    assert_eq!(parsed.fields.get("seconds").map(String::as_str), Some("10"));
    assert_eq!(parsed.files.len(), 1);
    assert_eq!(parsed.files[0].1.name, "ref.png");
    assert_eq!(parsed.files[0].1.mime_type, "image/png");
  }
}
