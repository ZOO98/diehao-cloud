// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Copyright (c) 2026 ZOO98
// Diehao Cloud Server — Headless Muse Protocol Core + Multi-Agent Orchestrator
// + AI-Native FTS5 Shared Notes + ntfy Push + Remote Chrome Bridge.

#![allow(dead_code)]

mod api;
mod browser_hub;
mod crypto;
mod db;
mod ntfy;
mod orchestrator;
mod shim;

// Re-export headless shim modules at crate root so upstream `protocol_muse.rs`,
// `protocol_client.rs`, and `note_agent.rs` compile directly with zero code duplication!
pub use shim::{extensions, observability, platform, providers, proxy_bridge, storage};

#[path = "../../src-tauri/src/protocol_client.rs"]
pub mod protocol_client;

#[path = "../../src-tauri/src/protocol_muse.rs"]
pub mod protocol_muse;

#[path = "../../src-tauri/src/note_agent.rs"]
pub mod note_agent;

use api::{build_router, AppState};
use browser_hub::BrowserBridgeHub;
use crypto::derive_master_key;
use db::Database;
use ntfy::{NtfyClient, NtfyConfig};
use orchestrator::Orchestrator;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

#[tokio::main]
async fn main() {
  let _ = rustls::crypto::ring::default_provider().install_default();

  let bind_addr: SocketAddr = std::env::var("DIEHAO_BIND")
    .unwrap_or_else(|_| "127.0.0.1:8790".to_string())
    .parse()
    .expect("invalid DIEHAO_BIND address");

  let data_dir = PathBuf::from(
    std::env::var("DIEHAO_DATA_DIR").unwrap_or_else(|_| "./data".to_string()),
  );
  let db_path = data_dir.join("diehao_cloud.db");

  let raw_master_key = std::env::var("DIEHAO_MASTER_KEY")
    .ok()
    .filter(|s| !s.trim().is_empty())
    .unwrap_or_else(|| {
      eprintln!("[WARN] DIEHAO_MASTER_KEY not set — generating/loading local key file");
      let key_file = data_dir.join(".master_key");
      if let Ok(existing) = std::fs::read_to_string(&key_file) {
        if !existing.trim().is_empty() {
          return existing.trim().to_string();
        }
      }
      let _ = std::fs::create_dir_all(&data_dir);
      let gen = crypto::random_token(32);
      let _ = std::fs::write(&key_file, &gen);
      gen
    });

  let setup_token = std::env::var("DIEHAO_SETUP_TOKEN")
    .ok()
    .map(|s| s.trim().to_string())
    .filter(|s| !s.is_empty());

  let public_url = std::env::var("DIEHAO_PUBLIC_URL")
    .unwrap_or_else(|_| "https://diehao.tsang98.studio".to_string())
    .trim()
    .trim_end_matches('/')
    .to_string();

  let static_dir = std::env::var("DIEHAO_STATIC_DIR")
    .ok()
    .map(PathBuf::from)
    .or_else(|| {
      let candidate = PathBuf::from("cloud-web/dist");
      candidate.exists().then_some(candidate)
    });

  let db = Database::open(&db_path, derive_master_key(&raw_master_key))
    .expect("failed to initialize diehao_cloud.db");
  let ntfy = NtfyClient::new(NtfyConfig::from_env());
  let (events_tx, _) = broadcast::channel::<String>(512);
  let orch = Arc::new(Orchestrator::new(
    db.clone(),
    ntfy.clone(),
    events_tx.clone(),
  ));
  Arc::clone(&orch).spawn_keepalive_daemon();

  let state = Arc::new(AppState {
    db,
    ntfy,
    orch,
    browser_hub: BrowserBridgeHub::new(),
    events_tx,
    setup_token,
    public_url,
    login_attempts: Arc::new(Mutex::new(HashMap::new())),
  });

  let app = build_router(state, static_dir);
  eprintln!(
    "[INFO] diehao-cloud-server v{} listening on http://{bind_addr} (db={})",
    env!("CARGO_PKG_VERSION"),
    db_path.display()
  );
  let listener = tokio::net::TcpListener::bind(bind_addr)
    .await
    .expect("failed to bind TCP listener");
  axum::serve(listener, app).await.expect("server error");
}

#[cfg(test)]
mod integration_tests {
  use super::*;
  use axum::body::Body;
  use axum::http::{Request, StatusCode};
  use tower::ServiceExt;

  #[tokio::test]
  async fn full_auth_notes_handoff_lifecycle() {
    let tmp = std::env::temp_dir().join(format!("diehao_cloud_test_{}", uuid::Uuid::new_v4()));
    let db = Database::open(&tmp.join("test.db"), derive_master_key("test-master")).unwrap();
    let (tx, _) = broadcast::channel(32);
    let ntfy = NtfyClient::new(None);
    let orch = Arc::new(Orchestrator::new(db.clone(), ntfy.clone(), tx.clone()));
    let state = Arc::new(AppState {
      db: db.clone(),
      ntfy,
      orch,
      browser_hub: BrowserBridgeHub::new(),
      events_tx: tx,
      setup_token: Some("init-secret".to_string()),
      public_url: "https://diehao.tsang98.studio".to_string(),
      login_attempts: Arc::new(Mutex::new(HashMap::new())),
    });
    let app = build_router(state, None);

    // 1. Health check
    let res = app
      .clone()
      .oneshot(Request::builder().uri("/health").body(Body::empty()).unwrap())
      .await
      .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    // 2. Setup owner account
    let res = app
      .clone()
      .oneshot(
        Request::builder()
          .method("POST")
          .uri("/api/v1/auth/setup")
          .header("content-type", "application/json")
          .body(Body::from(
            r#"{"username":"owner","password":"StrongPassword123!","setupToken":"init-secret"}"#,
          ))
          .unwrap(),
      )
      .await
      .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(res.into_body(), 1024 * 1024)
      .await
      .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let token = body["token"].as_str().unwrap().to_string();

    // 3. Create Muse account & issue + redeem single-use WebView handoff ticket
    let acc = db
      .create_account("Muse主号", "session=secret_cookie_12345", None, false)
      .unwrap();
    let ticket = db
      .issue_handoff_ticket(&acc.id, "https://muse.ai/s/abc")
      .unwrap();
    let redeemed = db.redeem_handoff_ticket(&ticket.ticket).unwrap();
    assert_eq!(redeemed.cookie, "session=secret_cookie_12345");
    assert_eq!(redeemed.muse_url, "https://muse.ai/s/abc");
    // Second redeem must fail (single-use)
    assert!(db.redeem_handoff_ticket(&ticket.ticket).is_err());

    // 4. Shared Notes: create, FTS5 search, section patch, revision history, rollback
    let note = db
      .upsert_note(
        None,
        "架构方案",
        "# 架构方案\n\n## 部署\n首尔主节点",
        &["cloud".to_string()],
        true.into(),
        Some("Muse主号"),
        None,
        "Muse主号",
        "init",
      )
      .unwrap();
    let patched = db
      .patch_note_section(&note.id, "部署", "首尔主节点 + 东京 ntfy 推送", "小猿")
      .unwrap();
    assert_eq!(patched.version, 2);
    assert!(patched.content.contains("东京 ntfy"));
    let hits = db.list_notes(Some("ntfy")).unwrap();
    assert_eq!(hits.len(), 1);
    let rolled = db.rollback_note(&note.id, 1, "我").unwrap();
    assert_eq!(rolled.version, 3);
    assert!(!rolled.content.contains("东京 ntfy"));

    // 5. Verify authenticated API returns notes
    let res = app
      .oneshot(
        Request::builder()
          .uri("/api/v1/notes")
          .header("authorization", format!("Bearer {token}"))
          .body(Body::empty())
          .unwrap(),
      )
      .await
      .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let _ = std::fs::remove_dir_all(&tmp);
  }
}
