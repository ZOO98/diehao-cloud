// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Copyright (c) 2026 ZOO98
// Cloud-hosted Remote Browser Bridge Hub:
// Allows the user's local Chrome Extension (`browser-extension/`) to maintain a
// secure outbound `wss://` connection to Cloud Diehao, so cloud Muse can inspect
// and control local Chrome tabs (with risk assessment & approval gating).

use axum::extract::ws::{Message, WebSocket};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, oneshot, Mutex};
use uuid::Uuid;

fn now_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_millis() as u64)
    .unwrap_or(0)
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectedBrowserClient {
  pub client_id: String,
  pub label: String,
  pub extension_version: String,
  pub connected_at_ms: u64,
  pub last_ping_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrowserCommandRequest {
  #[serde(default)]
  pub client_id: Option<String>,
  pub method: String, // e.g. "get_page_snapshot", "execute_action", "list_tabs"
  #[serde(default)]
  pub params: Value,
}

struct ClientHandle {
  info: ConnectedBrowserClient,
  tx: mpsc::UnboundedSender<String>,
}

#[derive(Clone, Default)]
pub struct BrowserBridgeHub {
  inner: Arc<Mutex<HubState>>,
}

#[derive(Default)]
struct HubState {
  clients: HashMap<String, ClientHandle>,
  pending: HashMap<String, oneshot::Sender<Result<Value, String>>>,
}

impl BrowserBridgeHub {
  pub fn new() -> Self {
    Self::default()
  }

  pub async fn list_clients(&self) -> Vec<ConnectedBrowserClient> {
    let st = self.inner.lock().await;
    st.clients.values().map(|c| c.info.clone()).collect()
  }

  pub async fn send_rpc(
    &self,
    client_id: Option<&str>,
    method: &str,
    params: Value,
    timeout_secs: u64,
  ) -> Result<Value, String> {
    let rpc_id = Uuid::new_v4().hyphenated().to_string();
    let (resp_tx, resp_rx) = oneshot::channel();
    let payload = json!({
      "type": "rpc_request",
      "requestId": rpc_id,
      "method": method,
      "params": params,
    })
    .to_string();

    {
      let mut st = self.inner.lock().await;
      let target = if let Some(cid) = client_id.filter(|s| !s.trim().is_empty()) {
        st.clients.get(cid)
      } else {
        st.clients.values().next()
      };
      let Some(handle) = target else {
        return Err("当前没有已连接的本地 Chrome 扩展客户端".to_string());
      };
      handle
        .tx
        .send(payload)
        .map_err(|_| "Chrome 扩展连接已断开".to_string())?;
      st.pending.insert(rpc_id.clone(), resp_tx);
    }

    match tokio::time::timeout(Duration::from_secs(timeout_secs.clamp(3, 60)), resp_rx).await {
      Ok(Ok(res)) => res,
      Ok(Err(_)) => Err("Chrome 扩展 RPC 通道关闭".to_string()),
      Err(_) => {
        let mut st = self.inner.lock().await;
        st.pending.remove(&rpc_id);
        Err("Chrome 扩展执行超时".to_string())
      }
    }
  }

  async fn register_client(
    &self,
    cid: String,
    lbl: String,
    ver: String,
    tx: mpsc::UnboundedSender<String>,
  ) {
    let now = now_ms();
    let mut st = self.inner.lock().await;
    st.clients.insert(
      cid.clone(),
      ClientHandle {
        info: ConnectedBrowserClient {
          client_id: cid,
          label: lbl,
          extension_version: ver,
          connected_at_ms: now,
          last_ping_ms: now,
        },
        tx,
      },
    );
  }

  pub async fn handle_socket(
    &self,
    socket: WebSocket,
    expected_token: String,
    label: String,
    ext_version: String,
    on_change: impl Fn() + Send + Sync + 'static,
  ) {
    let (mut ws_tx, mut ws_rx) = socket.split();
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();
    let client_id = Uuid::new_v4().hyphenated().to_string();
    let mut authenticated = !expected_token.is_empty() && false;
    // If query already validated token, caller passes empty expected_token
    if expected_token.is_empty() {
      authenticated = true;
    }

    if authenticated {
      self
        .register_client(
          client_id.clone(),
          label.clone(),
          ext_version.clone(),
          out_tx.clone(),
        )
        .await;
      let _ = out_tx.send(
        json!({
          "type": "auth_ok",
          "clientId": client_id,
          "mode": "cloud",
        })
        .to_string(),
      );
      on_change();
    }

    let writer = tokio::spawn(async move {
      while let Some(text) = out_rx.recv().await {
        if ws_tx.send(Message::Text(text)).await.is_err() {
          break;
        }
      }
    });

    while let Some(Ok(msg)) = ws_rx.next().await {
      match msg {
        Message::Text(txt) => {
          let Ok(val) = serde_json::from_str::<Value>(&txt) else {
            continue;
          };
          let msg_type = val.get("type").and_then(|v| v.as_str()).unwrap_or("");
          if !authenticated {
            if msg_type == "auth" {
              let tok = val.get("token").and_then(|v| v.as_str()).unwrap_or("");
              if crate::crypto::constant_time_eq(tok.as_bytes(), expected_token.as_bytes()) {
                authenticated = true;
                let lbl = val
                  .get("label")
                  .and_then(|v| v.as_str())
                  .filter(|s| !s.trim().is_empty())
                  .unwrap_or(&label)
                  .to_string();
                let ver = val
                  .get("extensionVersion")
                  .and_then(|v| v.as_str())
                  .unwrap_or(&ext_version)
                  .to_string();
                self
                  .register_client(client_id.clone(), lbl, ver, out_tx.clone())
                  .await;
                let _ = out_tx.send(
                  json!({
                    "type": "auth_ok",
                    "clientId": client_id,
                    "mode": "cloud",
                  })
                  .to_string(),
                );
                on_change();
              } else {
                let _ = out_tx.send(json!({"type": "auth_error", "error": "invalid token"}).to_string());
                break;
              }
            }
            continue;
          }

          match msg_type {
            "ping" => {
              {
                let mut st = self.inner.lock().await;
                if let Some(c) = st.clients.get_mut(&client_id) {
                  c.info.last_ping_ms = now_ms();
                }
              }
              let _ = out_tx.send(json!({"type": "pong", "ts": now_ms()}).to_string());
            }
            "rpc_response" | "snapshot_result" | "action_result" => {
              let req_id = val
                .get("requestId")
                .or_else(|| val.get("id"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
              if !req_id.is_empty() {
                let tx = {
                  let mut st = self.inner.lock().await;
                  st.pending.remove(req_id)
                };
                if let Some(tx) = tx {
                  if let Some(err) = val.get("error").and_then(|v| v.as_str()).filter(|s| !s.is_empty()) {
                    let _ = tx.send(Err(err.to_string()));
                  } else {
                    let data = val.get("result").or_else(|| val.get("data")).cloned().unwrap_or(val);
                    let _ = tx.send(Ok(data));
                  }
                }
              }
            }
            _ => {}
          }
        }
        Message::Close(_) => break,
        _ => {}
      }
    }

    {
      let mut st = self.inner.lock().await;
      st.clients.remove(&client_id);
    }
    writer.abort();
    on_change();
  }
}
