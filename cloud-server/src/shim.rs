// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Copyright (c) 2026 ZOO98
// Headless compatibility shim allowing `cloud-server` to directly compile
// upstream `protocol_muse.rs`, `protocol_client.rs`, and `note_agent.rs`
// with zero Tauri / GUI dependencies.

pub mod observability {
  pub fn log_event(level: &str, category: &str, message: &str) {
    let ts = std::time::SystemTime::now()
      .duration_since(std::time::UNIX_EPOCH)
      .map(|d| d.as_secs())
      .unwrap_or(0);
    if matches!(level, "ERROR" | "WARN" | "INFO") {
      eprintln!("[{ts}] [{level}] [{category}] {message}");
    }
  }
}

pub mod extensions {
  pub fn is_studio_manual_approval(_approval_id: &str, _session_id: Option<&str>) -> bool {
    false
  }

  pub fn is_plugin_media_download_host(
    _provider_id: &crate::providers::ProviderId,
    _host: &str,
  ) -> bool {
    false
  }
}

pub mod providers {
  use serde::{Deserialize, Serialize};

  #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
  #[serde(transparent)]
  pub struct ProviderId(pub String);

  impl ProviderId {
    pub fn muse() -> Self {
      Self("muse".to_string())
    }
    pub fn hark() -> Self {
      Self("hark".to_string())
    }
    pub fn cue() -> Self {
      Self("cue".to_string())
    }
    pub fn xiaodou() -> Self {
      Self("xiaodou".to_string())
    }
    pub fn dot() -> Self {
      Self("dot".to_string())
    }
    pub fn gemini() -> Self {
      Self("gemini".to_string())
    }
    pub fn as_str(&self) -> &str {
      &self.0
    }
    pub fn is_muse(&self) -> bool {
      self.0 == "muse"
    }
    pub fn is_hark(&self) -> bool {
      self.0 == "hark"
    }
    pub fn is_cue(&self) -> bool {
      self.0 == "cue"
    }
    pub fn is_xiaodou(&self) -> bool {
      self.0 == "xiaodou"
    }
    pub fn is_dot(&self) -> bool {
      self.0 == "dot"
    }
    pub fn is_gemini(&self) -> bool {
      self.0 == "gemini"
    }
    pub fn is_plugin(&self) -> bool {
      self.0.starts_with("plugin:")
    }
  }
}

pub mod storage {
  use serde::{Deserialize, Serialize};

  #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
  #[serde(rename_all = "camelCase")]
  pub struct QuotaDetail {
    #[serde(default)]
    pub plan_label: String,
    #[serde(default)]
    pub plan_value: String,
    #[serde(default)]
    pub plan_subtext: Option<String>,
    #[serde(default)]
    pub plan_used_percent: Option<u8>,
    #[serde(default)]
    pub extra_label: Option<String>,
    #[serde(default)]
    pub extra_value: Option<String>,
    #[serde(default)]
    pub extra_subtext: Option<String>,
    #[serde(default)]
    pub extra_used_percent: Option<u8>,
  }

  #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
  #[serde(rename_all = "camelCase")]
  pub struct GroupMediaAttachment {
    pub kind: String,
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_preview: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sync_blob_sha256: Option<String>,
  }

  #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
  #[serde(rename_all = "camelCase")]
  pub struct DirectApprovalOption {
    pub label: String,
    pub decision: String,
    #[serde(default)]
    pub destructive: bool,
  }

  #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
  #[serde(rename_all = "camelCase")]
  pub struct DirectApprovalRequest {
    pub provider: String,
    pub approval_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_hint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_revision: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_always_scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_placeholder: Option<String>,
    pub summary: String,
    #[serde(default)]
    pub options: Vec<DirectApprovalOption>,
  }

  #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
  #[serde(rename_all = "snake_case")]
  pub enum AiNoteActionKind {
    Create,
    Append,
    Replace,
    Delete,
    Read,
  }

  #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
  #[serde(rename_all = "camelCase")]
  pub struct NoteRecord {
    pub id: String,
    pub title: String,
    #[serde(default)]
    pub content: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default)]
    pub pinned: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_label: Option<String>,
    #[serde(default)]
    pub created_at_ms: u64,
    #[serde(default)]
    pub updated_at_ms: u64,
  }
}

pub mod platform {
  use std::sync::{Arc, OnceLock};

  fn build_tls_config(alpn_http1_only: bool) -> Arc<rustls::ClientConfig> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut root_store = rustls::RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let mut cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
      rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .expect("valid TLS protocol versions")
    .with_root_certificates(root_store)
    .with_no_client_auth();
    cfg.alpn_protocols = if alpn_http1_only {
      vec![b"http/1.1".to_vec()]
    } else {
      vec![b"h2".to_vec(), b"http/1.1".to_vec()]
    };
    Arc::new(cfg)
  }

  pub fn new_reqwest_client_builder_with_alpn(alpn_http1_only: bool) -> reqwest::ClientBuilder {
    static TLS_H1: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    static TLS_H2: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    let cfg = if alpn_http1_only {
      TLS_H1.get_or_init(|| build_tls_config(true)).clone()
    } else {
      TLS_H2.get_or_init(|| build_tls_config(false)).clone()
    };
    reqwest::Client::builder().use_preconfigured_tls((*cfg).clone())
  }

  pub fn new_reqwest_client_builder() -> reqwest::ClientBuilder {
    new_reqwest_client_builder_with_alpn(false)
  }
}

pub mod proxy_bridge {
  use base64::Engine as _;
  use tokio::io::{AsyncReadExt, AsyncWriteExt};
  use tokio::net::TcpStream;

  pub fn is_dynamic_rotating_proxy(_proxy_url: &url::Url) -> bool {
    false
  }

  pub fn resolve_local_http_proxy(upstream: &url::Url) -> Result<url::Url, String> {
    Ok(upstream.clone())
  }

  pub fn resolve_media_http_proxy(upstream: &url::Url) -> Result<url::Url, String> {
    if !matches!(upstream.scheme(), "http" | "https" | "socks5" | "socks5h") {
      return Err("媒体下载代理协议不受支持".to_string());
    }
    Ok(upstream.clone())
  }

  /// Headless TCP dialer supporting direct, HTTP CONNECT, and SOCKS5/SOCKS5H proxies
  /// (including optional Basic / RFC-1929 username+password auth).
  pub async fn connect_proxied_tcp(
    proxy_url: Option<&url::Url>,
    target_host: &str,
    target_port: u16,
  ) -> Result<TcpStream, String> {
    let clean_host = target_host.trim_matches(['[', ']']);
    let Some(proxy) = proxy_url else {
      return TcpStream::connect((clean_host, target_port))
        .await
        .map_err(|e| format!("直连 {clean_host}:{target_port} 失败: {e}"));
    };

    let p_host = proxy
      .host_str()
      .ok_or_else(|| "代理地址缺少主机名".to_string())?;
    let p_port = proxy.port_or_known_default().unwrap_or(8080);

    let mut stream = TcpStream::connect((p_host, p_port))
      .await
      .map_err(|e| format!("连接代理 {p_host}:{p_port} 失败: {e}"))?;
    let _ = stream.set_nodelay(true);

    match proxy.scheme() {
      "http" | "https" => {
        let mut req = format!(
          "CONNECT {clean_host}:{target_port} HTTP/1.1\r\nHost: {clean_host}:{target_port}\r\nProxy-Connection: Keep-Alive\r\n"
        );
        if !proxy.username().is_empty() || proxy.password().is_some() {
          let user = url::form_urlencoded::parse(format!("u={}", proxy.username()).as_bytes())
            .next()
            .map(|(_, v)| v.into_owned())
            .unwrap_or_else(|| proxy.username().to_string());
          let pass = proxy
            .password()
            .map(|p| {
              url::form_urlencoded::parse(format!("p={p}").as_bytes())
                .next()
                .map(|(_, v)| v.into_owned())
                .unwrap_or_else(|| p.to_string())
            })
            .unwrap_or_default();
          let cred = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"));
          req.push_str(&format!("Proxy-Authorization: Basic {cred}\r\n"));
        }
        req.push_str("\r\n");
        stream
          .write_all(req.as_bytes())
          .await
          .map_err(|e| format!("写入 HTTP CONNECT 失败: {e}"))?;

        let mut buf = Vec::with_capacity(512);
        let mut byte = [0u8; 1];
        while buf.len() < 8192 {
          stream
            .read_exact(&mut byte)
            .await
            .map_err(|e| format!("读取代理响应失败: {e}"))?;
          buf.push(byte[0]);
          if buf.ends_with(b"\r\n\r\n") {
            break;
          }
        }
        let header = String::from_utf8_lossy(&buf);
        let status_line = header.lines().next().unwrap_or("");
        if !status_line.contains(" 200 ") && !status_line.ends_with(" 200") {
          return Err(format!("HTTP 代理 CONNECT 被拒绝: {status_line}"));
        }
        Ok(stream)
      }
      "socks5" | "socks5h" => {
        let has_auth = !proxy.username().is_empty() || proxy.password().is_some();
        let greeting: Vec<u8> = if has_auth {
          vec![0x05, 0x02, 0x00, 0x02]
        } else {
          vec![0x05, 0x01, 0x00]
        };
        stream
          .write_all(&greeting)
          .await
          .map_err(|e| format!("SOCKS5 握手发送失败: {e}"))?;
        let mut resp = [0u8; 2];
        stream
          .read_exact(&mut resp)
          .await
          .map_err(|e| format!("SOCKS5 握手读取失败: {e}"))?;
        if resp[0] != 0x05 {
          return Err("代理非 SOCKS5 协议".to_string());
        }
        if resp[1] == 0x02 {
          let user = proxy.username().as_bytes();
          let pass = proxy.password().unwrap_or("").as_bytes();
          if user.len() > 255 || pass.len() > 255 {
            return Err("SOCKS5 用户名或密码过长".to_string());
          }
          let mut auth_pkt = Vec::with_capacity(3 + user.len() + pass.len());
          auth_pkt.push(0x01);
          auth_pkt.push(user.len() as u8);
          auth_pkt.extend_from_slice(user);
          auth_pkt.push(pass.len() as u8);
          auth_pkt.extend_from_slice(pass);
          stream
            .write_all(&auth_pkt)
            .await
            .map_err(|e| format!("SOCKS5 认证发送失败: {e}"))?;
          let mut aresp = [0u8; 2];
          stream
            .read_exact(&mut aresp)
            .await
            .map_err(|e| format!("SOCKS5 认证读取失败: {e}"))?;
          if aresp[1] != 0x00 {
            return Err("SOCKS5 认证失败".to_string());
          }
        } else if resp[1] != 0x00 {
          return Err(format!("SOCKS5 不支持的认证方式: {}", resp[1]));
        }

        let host_bytes = clean_host.as_bytes();
        if host_bytes.len() > 255 {
          return Err("目标主机名过长".to_string());
        }
        let mut req = Vec::with_capacity(7 + host_bytes.len());
        req.extend_from_slice(&[0x05, 0x01, 0x00, 0x03, host_bytes.len() as u8]);
        req.extend_from_slice(host_bytes);
        req.extend_from_slice(&target_port.to_be_bytes());
        stream
          .write_all(&req)
          .await
          .map_err(|e| format!("SOCKS5 CONNECT 发送失败: {e}"))?;

        let mut head = [0u8; 4];
        stream
          .read_exact(&mut head)
          .await
          .map_err(|e| format!("SOCKS5 CONNECT 响应失败: {e}"))?;
        if head[1] != 0x00 {
          return Err(format!("SOCKS5 CONNECT 失败，错误码: {}", head[1]));
        }
        match head[3] {
          0x01 => {
            let mut skip = [0u8; 6];
            stream.read_exact(&mut skip).await.map_err(|e| e.to_string())?;
          }
          0x03 => {
            let mut len = [0u8; 1];
            stream.read_exact(&mut len).await.map_err(|e| e.to_string())?;
            let mut skip = vec![0u8; len[0] as usize + 2];
            stream.read_exact(&mut skip).await.map_err(|e| e.to_string())?;
          }
          0x04 => {
            let mut skip = [0u8; 18];
            stream.read_exact(&mut skip).await.map_err(|e| e.to_string())?;
          }
          _ => return Err("SOCKS5 返回未知地址类型".to_string()),
        }
        Ok(stream)
      }
      other => Err(format!("暂不支持的代理协议: {other}")),
    }
  }
}
