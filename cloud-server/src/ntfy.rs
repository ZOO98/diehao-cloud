// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Copyright (c) 2026 ZOO98
// Proxy-free push signaling client targeting self-hosted ntfy (e.g. Tokyo ntfy POP).

use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct NtfyConfig {
  pub base_url: String,
  pub topic: String,
  pub token: String,
  pub public_app_url: String,
}

impl NtfyConfig {
  pub fn from_env() -> Option<Self> {
    let base_url = std::env::var("DIEHAO_NTFY_URL")
      .unwrap_or_default()
      .trim()
      .trim_end_matches('/')
      .to_string();
    let topic = std::env::var("DIEHAO_NTFY_TOPIC")
      .unwrap_or_default()
      .trim()
      .to_string();
    if base_url.is_empty() || topic.is_empty() {
      return None;
    }
    let token = std::env::var("DIEHAO_NTFY_TOKEN")
      .unwrap_or_default()
      .trim()
      .to_string();
    let public_app_url = std::env::var("DIEHAO_PUBLIC_URL")
      .unwrap_or_else(|_| "https://diehao.tsang98.studio".to_string())
      .trim()
      .trim_end_matches('/')
      .to_string();
    Some(Self {
      base_url,
      topic,
      token,
      public_app_url,
    })
  }
}

#[derive(Clone)]
pub struct NtfyClient {
  cfg: Option<Arc<NtfyConfig>>,
  http: reqwest::Client,
}

impl NtfyClient {
  pub fn new(cfg: Option<NtfyConfig>) -> Self {
    let http = crate::platform::new_reqwest_client_builder()
      .timeout(Duration::from_secs(10))
      .build()
      .unwrap_or_else(|_| reqwest::Client::new());
    Self {
      cfg: cfg.map(Arc::new),
      http,
    }
  }

  pub fn is_configured(&self) -> bool {
    self.cfg.is_some()
  }

  pub fn topic_preview(&self) -> Option<String> {
    self.cfg.as_ref().map(|c| c.topic.clone())
  }

  pub async fn send(
    &self,
    title: &str,
    body: &str,
    priority: u8,
    tags: &str,
    click_path: Option<&str>,
  ) -> Result<(), String> {
    let Some(cfg) = self.cfg.as_ref() else {
      return Err("ntfy push not configured".to_string());
    };
    let url = format!("{}/{}", cfg.base_url, cfg.topic);
    let mut req = self
      .http
      .post(&url)
      .header("Title", title.replace(['\r', '\n'], " "))
      .header("Priority", priority.clamp(1, 5).to_string())
      .header("Tags", tags)
      .body(body.to_string());

    if !cfg.token.is_empty() {
      req = req.bearer_auth(&cfg.token);
    }
    if let Some(path) = click_path {
      let full = if path.starts_with("http://") || path.starts_with("https://") {
        path.to_string()
      } else {
        format!("{}/{}", cfg.public_app_url, path.trim_start_matches('/'))
      };
      req = req.header("Click", full);
    }

    let resp = req
      .send()
      .await
      .map_err(|e| format!("ntfy send failed: {e}"))?;
    if !resp.status().is_success() {
      let code = resp.status();
      let txt = resp.text().await.unwrap_or_default();
      return Err(format!("ntfy returned {code}: {txt}"));
    }
    Ok(())
  }

  pub fn notify_async(
    &self,
    title: impl Into<String>,
    body: impl Into<String>,
    priority: u8,
    tags: impl Into<String>,
    click_path: Option<String>,
  ) {
    if self.cfg.is_none() {
      return;
    }
    let me = self.clone();
    let title = title.into();
    let body = body.into();
    let tags = tags.into();
    tokio::spawn(async move {
      if let Err(e) = me.send(&title, &body, priority, &tags, click_path.as_deref()).await {
        crate::observability::log_event("WARN", "ntfy", &e);
      }
    });
  }
}
