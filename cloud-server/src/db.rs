// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Copyright (c) 2026 ZOO98
// SQLite WAL + FTS5 Single-Source-of-Truth database for Diehao Cloud Server.

use crate::crypto::{decrypt_secret, encrypt_secret, mask_secret, random_token, sha256_hex};
use crate::storage::{DirectApprovalRequest, GroupMediaAttachment, NoteRecord, QuotaDetail};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

pub fn now_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_millis() as u64)
    .unwrap_or(0)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserInfo {
  pub id: String,
  pub username: String,
  pub totp_enabled: bool,
  pub created_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeviceInfo {
  pub id: String,
  pub name: String,
  pub platform: String,
  pub created_at_ms: u64,
  pub last_seen_ms: u64,
  pub current: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyView {
  pub id: String,
  pub name: String,
  pub proxy_preview: String,
  pub scheme: String,
  pub host_hint: String,
  pub region: String,
  pub exit_ip: Option<String>,
  pub latency_ms: Option<u64>,
  pub status: String,
  pub bound_account_count: usize,
  pub updated_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountView {
  pub id: String,
  pub alias: String,
  pub provider: String,
  pub display_name: Option<String>,
  pub status: String,
  pub mode: String,
  pub has_cookie: bool,
  pub cookie_preview: String,
  pub cookie_version: u64,
  pub proxy_id: Option<String>,
  pub proxy_name: Option<String>,
  pub proxy_exit_ip: Option<String>,
  pub same_ip_warning: bool,
  pub quota: Option<QuotaDetail>,
  pub active_thread_id: Option<String>,
  pub auto_approve: bool,
  pub last_keepalive_ms: Option<u64>,
  pub last_error: Option<String>,
  pub updated_at_ms: u64,
}

#[derive(Debug, Clone)]
pub struct AccountSecretRow {
  pub id: String,
  pub alias: String,
  pub cookie: String,
  pub cookie_version: u64,
  pub proxy_id: Option<String>,
  pub proxy_url: Option<String>,
  pub auto_approve: bool,
  pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AssistantView {
  pub id: String,
  pub name: String,
  pub kind: String,
  pub endpoint_url: String,
  pub model: String,
  pub system_prompt: String,
  pub has_api_key: bool,
  pub api_key_preview: String,
  pub enabled: bool,
  pub updated_at_ms: u64,
}

#[derive(Debug, Clone)]
pub struct AssistantSecretRow {
  pub id: String,
  pub name: String,
  pub kind: String,
  pub endpoint_url: String,
  pub api_key: String,
  pub model: String,
  pub system_prompt: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadView {
  pub id: String,
  pub account_id: String,
  pub title: String,
  pub muse_session_id: Option<String>,
  pub muse_url: String,
  pub is_main: bool,
  pub message_count: u64,
  pub updated_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DirectMessageView {
  pub id: String,
  pub thread_id: String,
  pub account_id: String,
  pub role: String,
  pub content: String,
  pub status: String,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub progress: Option<String>,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub media: Vec<GroupMediaAttachment>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub pending_approval: Option<DirectApprovalRequest>,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub note_actions: Vec<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub error: Option<String>,
  pub created_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupMemberRef {
  pub kind: String, // "muse" | "assistant"
  pub id: String,
  pub alias: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupView {
  pub id: String,
  pub name: String,
  pub mode: String, // "directed" | "roundtable"
  pub members: Vec<GroupMemberRef>,
  pub system_prompt: String,
  pub updated_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupMessageView {
  pub id: String,
  pub group_id: String,
  pub role: String,
  pub sender_kind: String,
  pub sender_id: String,
  pub sender_name: String,
  pub content: String,
  pub status: String,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub progress: Option<String>,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub targets: Vec<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub pending_approval: Option<DirectApprovalRequest>,
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub note_actions: Vec<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub error: Option<String>,
  pub created_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CloudNoteView {
  pub id: String,
  pub title: String,
  pub content: String,
  pub tags: Vec<String>,
  pub pinned: bool,
  pub source_label: Option<String>,
  pub version: u64,
  pub created_at_ms: u64,
  pub updated_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NoteRevisionView {
  pub id: String,
  pub note_id: String,
  pub version: u64,
  pub title: String,
  pub content: String,
  pub editor: String,
  pub summary: String,
  pub created_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HandoffTicketPayload {
  pub ticket: String,
  pub expires_at_ms: u64,
  pub account_id: String,
  pub account_alias: String,
  pub muse_url: String,
  pub deep_link: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RedeemedHandoff {
  pub account_id: String,
  pub account_alias: String,
  pub cookie: String,
  pub cookie_version: u64,
  pub proxy_url: Option<String>,
  pub muse_url: String,
}

#[derive(Clone)]
pub struct Database {
  conn: Arc<Mutex<Connection>>,
  master_key: [u8; 32],
}

impl Database {
  pub fn open(path: &Path, master_key: [u8; 32]) -> Result<Self, String> {
    if let Some(parent) = path.parent() {
      std::fs::create_dir_all(parent).map_err(|e| format!("create data dir: {e}"))?;
    }
    let conn = Connection::open(path).map_err(|e| format!("open sqlite: {e}"))?;
    conn
      .execute_batch(
        "
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        PRAGMA foreign_keys = ON;
        PRAGMA busy_timeout = 5000;
        ",
      )
      .map_err(|e| format!("sqlite pragma: {e}"))?;

    let db = Self {
      conn: Arc::new(Mutex::new(conn)),
      master_key,
    };
    db.migrate()?;
    Ok(db)
  }

  fn migrate(&self) -> Result<(), String> {
    let conn = self.conn.lock().map_err(|_| "db lock poisoned".to_string())?;
    conn
      .execute_batch(
        "
        CREATE TABLE IF NOT EXISTS users (
          id TEXT PRIMARY KEY,
          username TEXT NOT NULL UNIQUE,
          password_hash TEXT NOT NULL,
          totp_secret_enc TEXT NOT NULL DEFAULT '',
          totp_enabled INTEGER NOT NULL DEFAULT 0,
          created_at_ms INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS devices (
          id TEXT PRIMARY KEY,
          user_id TEXT NOT NULL,
          name TEXT NOT NULL,
          platform TEXT NOT NULL,
          token_hash TEXT NOT NULL UNIQUE,
          revoked INTEGER NOT NULL DEFAULT 0,
          created_at_ms INTEGER NOT NULL,
          last_seen_ms INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS settings (
          key TEXT PRIMARY KEY,
          value TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS proxies (
          id TEXT PRIMARY KEY,
          name TEXT NOT NULL,
          proxy_url_enc TEXT NOT NULL,
          scheme TEXT NOT NULL,
          host_hint TEXT NOT NULL,
          region TEXT NOT NULL DEFAULT '',
          exit_ip TEXT,
          latency_ms INTEGER,
          status TEXT NOT NULL DEFAULT 'unknown',
          updated_at_ms INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS accounts (
          id TEXT PRIMARY KEY,
          alias TEXT NOT NULL,
          provider TEXT NOT NULL DEFAULT 'muse',
          cookie_enc TEXT NOT NULL DEFAULT '',
          cookie_version INTEGER NOT NULL DEFAULT 1,
          proxy_id TEXT,
          status TEXT NOT NULL DEFAULT 'unknown',
          mode TEXT NOT NULL DEFAULT 'protocol',
          display_name TEXT,
          quota_json TEXT,
          active_thread_id TEXT,
          auto_approve INTEGER NOT NULL DEFAULT 0,
          last_keepalive_ms INTEGER,
          last_error TEXT,
          created_at_ms INTEGER NOT NULL,
          updated_at_ms INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS assistants (
          id TEXT PRIMARY KEY,
          name TEXT NOT NULL,
          kind TEXT NOT NULL DEFAULT 'openai_http',
          endpoint_url TEXT NOT NULL,
          api_key_enc TEXT NOT NULL DEFAULT '',
          model TEXT NOT NULL DEFAULT '',
          system_prompt TEXT NOT NULL DEFAULT '',
          enabled INTEGER NOT NULL DEFAULT 1,
          updated_at_ms INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS threads (
          id TEXT PRIMARY KEY,
          account_id TEXT NOT NULL,
          title TEXT NOT NULL,
          muse_session_id TEXT,
          is_main INTEGER NOT NULL DEFAULT 0,
          created_at_ms INTEGER NOT NULL,
          updated_at_ms INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS direct_messages (
          id TEXT PRIMARY KEY,
          thread_id TEXT NOT NULL,
          account_id TEXT NOT NULL,
          role TEXT NOT NULL,
          content TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'done',
          progress TEXT,
          media_json TEXT NOT NULL DEFAULT '[]',
          pending_approval_json TEXT,
          note_actions_json TEXT NOT NULL DEFAULT '[]',
          error TEXT,
          created_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_direct_messages_thread ON direct_messages(thread_id, created_at_ms);

        CREATE TABLE IF NOT EXISTS groups (
          id TEXT PRIMARY KEY,
          name TEXT NOT NULL,
          mode TEXT NOT NULL DEFAULT 'directed',
          members_json TEXT NOT NULL DEFAULT '[]',
          system_prompt TEXT NOT NULL DEFAULT '',
          created_at_ms INTEGER NOT NULL,
          updated_at_ms INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS group_messages (
          id TEXT PRIMARY KEY,
          group_id TEXT NOT NULL,
          role TEXT NOT NULL,
          sender_kind TEXT NOT NULL,
          sender_id TEXT NOT NULL,
          sender_name TEXT NOT NULL,
          content TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'done',
          progress TEXT,
          targets_json TEXT NOT NULL DEFAULT '[]',
          pending_approval_json TEXT,
          note_actions_json TEXT NOT NULL DEFAULT '[]',
          error TEXT,
          created_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_group_messages_group ON group_messages(group_id, created_at_ms);

        CREATE TABLE IF NOT EXISTS notes (
          id TEXT PRIMARY KEY,
          title TEXT NOT NULL,
          content TEXT NOT NULL DEFAULT '',
          tags_json TEXT NOT NULL DEFAULT '[]',
          pinned INTEGER NOT NULL DEFAULT 0,
          source_label TEXT,
          version INTEGER NOT NULL DEFAULT 1,
          created_at_ms INTEGER NOT NULL,
          updated_at_ms INTEGER NOT NULL
        );

        CREATE VIRTUAL TABLE IF NOT EXISTS notes_fts USING fts5(
          note_id UNINDEXED,
          title,
          content,
          tags,
          tokenize='unicode61'
        );

        CREATE TABLE IF NOT EXISTS note_revisions (
          id TEXT PRIMARY KEY,
          note_id TEXT NOT NULL,
          version INTEGER NOT NULL,
          title TEXT NOT NULL,
          content TEXT NOT NULL,
          editor TEXT NOT NULL,
          summary TEXT NOT NULL DEFAULT '',
          created_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_note_revisions_note ON note_revisions(note_id, version DESC);

        CREATE TABLE IF NOT EXISTS handoff_tickets (
          ticket_hash TEXT PRIMARY KEY,
          account_id TEXT NOT NULL,
          muse_url TEXT NOT NULL,
          expires_at_ms INTEGER NOT NULL,
          used INTEGER NOT NULL DEFAULT 0
        );
        ",
      )
      .map_err(|e| format!("sqlite migrate: {e}"))?;

    // Ensure browser bridge token exists
    let has_bt: Option<String> = conn
      .query_row(
        "SELECT value FROM settings WHERE key = 'browser_bridge_token'",
        [],
        |r| r.get(0),
      )
      .optional()
      .map_err(|e| e.to_string())?;
    if has_bt.is_none() {
      let tok = format!("dhb_{}", random_token(24));
      let enc = encrypt_secret(&self.master_key, &tok)?;
      conn
        .execute(
          "INSERT INTO settings(key, value) VALUES('browser_bridge_token', ?1)",
          params![enc],
        )
        .map_err(|e| e.to_string())?;
    }
    Ok(())
  }

  // ---------------- Auth & Devices ----------------

  pub fn has_any_user(&self) -> Result<bool, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let cnt: i64 = conn
      .query_row("SELECT COUNT(*) FROM users", [], |r| r.get(0))
      .map_err(|e| e.to_string())?;
    Ok(cnt > 0)
  }

  pub fn create_owner_user(&self, username: &str, password_hash: &str) -> Result<UserInfo, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let cnt: i64 = conn
      .query_row("SELECT COUNT(*) FROM users", [], |r| r.get(0))
      .map_err(|e| e.to_string())?;
    if cnt > 0 {
      return Err("系统已初始化，已永久关闭公开注册".to_string());
    }
    let id = Uuid::new_v4().hyphenated().to_string();
    let now = now_ms();
    conn
      .execute(
        "INSERT INTO users(id, username, password_hash, totp_secret_enc, totp_enabled, created_at_ms)
         VALUES(?1, ?2, ?3, '', 0, ?4)",
        params![id, username.trim(), password_hash, now as i64],
      )
      .map_err(|e| format!("create user: {e}"))?;
    Ok(UserInfo {
      id,
      username: username.trim().to_string(),
      totp_enabled: false,
      created_at_ms: now,
    })
  }

  pub fn find_user_for_login(
    &self,
    username: &str,
  ) -> Result<Option<(UserInfo, String, Option<String>)>, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let row: Option<(String, String, String, String, i64, i64)> = conn
      .query_row(
        "SELECT id, username, password_hash, totp_secret_enc, totp_enabled, created_at_ms
         FROM users WHERE LOWER(username) = LOWER(?1) LIMIT 1",
        params![username.trim()],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
      )
      .optional()
      .map_err(|e| e.to_string())?;
    let Some((id, uname, ph, totp_enc, totp_en, created)) = row else {
      return Ok(None);
    };
    let totp_secret = if totp_enc.is_empty() {
      None
    } else {
      Some(decrypt_secret(&self.master_key, &totp_enc)?)
    };
    Ok(Some((
      UserInfo {
        id,
        username: uname,
        totp_enabled: totp_en != 0,
        created_at_ms: created as u64,
      },
      ph,
      totp_secret,
    )))
  }

  pub fn create_device_session(
    &self,
    user_id: &str,
    device_name: &str,
    platform: &str,
  ) -> Result<(DeviceInfo, String), String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let id = Uuid::new_v4().hyphenated().to_string();
    let token = format!("dhc_{}", random_token(32));
    let hash = sha256_hex(&token);
    let now = now_ms();
    conn
      .execute(
        "INSERT INTO devices(id, user_id, name, platform, token_hash, revoked, created_at_ms, last_seen_ms)
         VALUES(?1, ?2, ?3, ?4, ?5, 0, ?6, ?6)",
        params![id, user_id, device_name.trim(), platform.trim(), hash, now as i64],
      )
      .map_err(|e| e.to_string())?;
    Ok((
      DeviceInfo {
        id,
        name: device_name.trim().to_string(),
        platform: platform.trim().to_string(),
        created_at_ms: now,
        last_seen_ms: now,
        current: true,
      },
      token,
    ))
  }

  pub fn verify_device_token(&self, token: &str) -> Result<Option<(String, String)>, String> {
    let hash = sha256_hex(token.trim());
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let row: Option<(String, String)> = conn
      .query_row(
        "SELECT id, user_id FROM devices WHERE token_hash = ?1 AND revoked = 0 LIMIT 1",
        params![hash],
        |r| Ok((r.get(0)?, r.get(1)?)),
      )
      .optional()
      .map_err(|e| e.to_string())?;
    if let Some((ref dev_id, _)) = row {
      let _ = conn.execute(
        "UPDATE devices SET last_seen_ms = ?1 WHERE id = ?2",
        params![now_ms() as i64, dev_id],
      );
    }
    Ok(row)
  }

  pub fn list_devices(&self, current_device_id: &str) -> Result<Vec<DeviceInfo>, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let mut stmt = conn
      .prepare(
        "SELECT id, name, platform, created_at_ms, last_seen_ms FROM devices WHERE revoked = 0 ORDER BY last_seen_ms DESC",
      )
      .map_err(|e| e.to_string())?;
    let rows = stmt
      .query_map([], |r| {
        let id: String = r.get(0)?;
        Ok(DeviceInfo {
          current: id == current_device_id,
          id,
          name: r.get(1)?,
          platform: r.get(2)?,
          created_at_ms: r.get::<_, i64>(3)? as u64,
          last_seen_ms: r.get::<_, i64>(4)? as u64,
        })
      })
      .map_err(|e| e.to_string())?;
    Ok(rows.filter_map(Result::ok).collect())
  }

  pub fn revoke_device(&self, device_id: &str) -> Result<(), String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    conn
      .execute(
        "UPDATE devices SET revoked = 1 WHERE id = ?1",
        params![device_id],
      )
      .map_err(|e| e.to_string())?;
    Ok(())
  }

  pub fn set_totp_secret(&self, user_id: &str, secret_b32: &str, enabled: bool) -> Result<(), String> {
    let enc = encrypt_secret(&self.master_key, secret_b32)?;
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    conn
      .execute(
        "UPDATE users SET totp_secret_enc = ?1, totp_enabled = ?2 WHERE id = ?3",
        params![enc, if enabled { 1 } else { 0 }, user_id],
      )
      .map_err(|e| e.to_string())?;
    Ok(())
  }

  pub fn get_totp_secret(&self, user_id: &str) -> Result<Option<(String, bool)>, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let row: Option<(String, i64)> = conn
      .query_row(
        "SELECT totp_secret_enc, totp_enabled FROM users WHERE id = ?1",
        params![user_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
      )
      .optional()
      .map_err(|e| e.to_string())?;
    let Some((enc, en)) = row else {
      return Ok(None);
    };
    if enc.is_empty() {
      return Ok(None);
    }
    Ok(Some((decrypt_secret(&self.master_key, &enc)?, en != 0)))
  }

  pub fn get_browser_bridge_token(&self) -> Result<String, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let enc: String = conn
      .query_row(
        "SELECT value FROM settings WHERE key = 'browser_bridge_token'",
        [],
        |r| r.get(0),
      )
      .map_err(|e| e.to_string())?;
    decrypt_secret(&self.master_key, &enc)
  }

  pub fn rotate_browser_bridge_token(&self) -> Result<String, String> {
    let tok = format!("dhb_{}", random_token(24));
    let enc = encrypt_secret(&self.master_key, &tok)?;
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    conn
      .execute(
        "INSERT INTO settings(key, value) VALUES('browser_bridge_token', ?1)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![enc],
      )
      .map_err(|e| e.to_string())?;
    Ok(tok)
  }

  // ---------------- Proxies ----------------

  pub fn list_proxies(&self) -> Result<Vec<ProxyView>, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let mut stmt = conn
      .prepare(
        "SELECT p.id, p.name, p.proxy_url_enc, p.scheme, p.host_hint, p.region, p.exit_ip, p.latency_ms, p.status, p.updated_at_ms,
                (SELECT COUNT(*) FROM accounts a WHERE a.proxy_id = p.id)
         FROM proxies p ORDER BY p.updated_at_ms DESC",
      )
      .map_err(|e| e.to_string())?;
    let rows = stmt
      .query_map([], |r| {
        let enc: String = r.get(2)?;
        let raw = decrypt_secret(&self.master_key, &enc).unwrap_or_default();
        Ok(ProxyView {
          id: r.get(0)?,
          name: r.get(1)?,
          proxy_preview: mask_secret(&raw),
          scheme: r.get(3)?,
          host_hint: r.get(4)?,
          region: r.get(5)?,
          exit_ip: r.get(6)?,
          latency_ms: r.get::<_, Option<i64>>(7)?.map(|v| v as u64),
          status: r.get(8)?,
          updated_at_ms: r.get::<_, i64>(9)? as u64,
          bound_account_count: r.get::<_, i64>(10)? as usize,
        })
      })
      .map_err(|e| e.to_string())?;
    Ok(rows.filter_map(Result::ok).collect())
  }

  pub fn upsert_proxy(
    &self,
    id: Option<String>,
    name: &str,
    proxy_url: &str,
    region: &str,
  ) -> Result<ProxyView, String> {
    let parsed = url::Url::parse(proxy_url.trim())
      .map_err(|e| format!("代理 URL 格式不正确 (需 http:// 或 socks5://): {e}"))?;
    if !matches!(parsed.scheme(), "http" | "https" | "socks5" | "socks5h") {
      return Err("仅支持 http / https / socks5 / socks5h 代理".to_string());
    }
    let scheme = parsed.scheme().to_string();
    let host_hint = format!(
      "{}:{}",
      parsed.host_str().unwrap_or("?"),
      parsed.port_or_known_default().unwrap_or(0)
    );
    let pid = id.unwrap_or_else(|| Uuid::new_v4().hyphenated().to_string());
    let enc = encrypt_secret(&self.master_key, proxy_url.trim())?;
    let now = now_ms();
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    conn
      .execute(
        "INSERT INTO proxies(id, name, proxy_url_enc, scheme, host_hint, region, status, updated_at_ms)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6, 'unknown', ?7)
         ON CONFLICT(id) DO UPDATE SET
           name=excluded.name, proxy_url_enc=excluded.proxy_url_enc, scheme=excluded.scheme,
           host_hint=excluded.host_hint, region=excluded.region, updated_at_ms=excluded.updated_at_ms",
        params![pid, name.trim(), enc, scheme, host_hint, region.trim(), now as i64],
      )
      .map_err(|e| e.to_string())?;
    drop(conn);
    self
      .list_proxies()?
      .into_iter()
      .find(|p| p.id == pid)
      .ok_or_else(|| "proxy not found after upsert".to_string())
  }

  pub fn get_proxy_url(&self, proxy_id: &str) -> Result<Option<String>, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let enc: Option<String> = conn
      .query_row(
        "SELECT proxy_url_enc FROM proxies WHERE id = ?1",
        params![proxy_id],
        |r| r.get(0),
      )
      .optional()
      .map_err(|e| e.to_string())?;
    match enc {
      Some(v) => Ok(Some(decrypt_secret(&self.master_key, &v)?)),
      None => Ok(None),
    }
  }

  pub fn update_proxy_probe(
    &self,
    proxy_id: &str,
    status: &str,
    latency_ms: Option<u64>,
    exit_ip: Option<&str>,
  ) -> Result<(), String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    conn
      .execute(
        "UPDATE proxies SET status = ?1, latency_ms = ?2, exit_ip = COALESCE(?3, exit_ip), updated_at_ms = ?4 WHERE id = ?5",
        params![
          status,
          latency_ms.map(|v| v as i64),
          exit_ip,
          now_ms() as i64,
          proxy_id
        ],
      )
      .map_err(|e| e.to_string())?;
    Ok(())
  }

  pub fn delete_proxy(&self, proxy_id: &str) -> Result<(), String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    conn
      .execute(
        "UPDATE accounts SET proxy_id = NULL WHERE proxy_id = ?1",
        params![proxy_id],
      )
      .map_err(|e| e.to_string())?;
    conn
      .execute("DELETE FROM proxies WHERE id = ?1", params![proxy_id])
      .map_err(|e| e.to_string())?;
    Ok(())
  }

  // ---------------- Muse Accounts ----------------

  pub fn list_accounts(&self) -> Result<Vec<AccountView>, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let mut stmt = conn
      .prepare(
        "SELECT a.id, a.alias, a.provider, a.display_name, a.status, a.mode, a.cookie_enc, a.cookie_version,
                a.proxy_id, p.name, p.exit_ip, a.quota_json, a.active_thread_id, a.auto_approve,
                a.last_keepalive_ms, a.last_error, a.updated_at_ms
         FROM accounts a
         LEFT JOIN proxies p ON p.id = a.proxy_id
         ORDER BY a.created_at_ms ASC",
      )
      .map_err(|e| e.to_string())?;

    let mut raw_list: Vec<AccountView> = stmt
      .query_map([], |r| {
        let cookie_enc: String = r.get(6)?;
        let raw_cookie = decrypt_secret(&self.master_key, &cookie_enc).unwrap_or_default();
        let quota_str: Option<String> = r.get(11)?;
        let quota = quota_str.and_then(|s| serde_json::from_str::<QuotaDetail>(&s).ok());
        Ok(AccountView {
          id: r.get(0)?,
          alias: r.get(1)?,
          provider: r.get(2)?,
          display_name: r.get(3)?,
          status: r.get(4)?,
          mode: r.get(5)?,
          has_cookie: !raw_cookie.trim().is_empty(),
          cookie_preview: mask_secret(&raw_cookie),
          cookie_version: r.get::<_, i64>(7)? as u64,
          proxy_id: r.get(8)?,
          proxy_name: r.get(9)?,
          proxy_exit_ip: r.get(10)?,
          same_ip_warning: false,
          quota,
          active_thread_id: r.get(12)?,
          auto_approve: r.get::<_, i64>(13)? != 0,
          last_keepalive_ms: r.get::<_, Option<i64>>(14)?.map(|v| v as u64),
          last_error: r.get(15)?,
          updated_at_ms: r.get::<_, i64>(16)? as u64,
        })
      })
      .map_err(|e| e.to_string())?
      .filter_map(Result::ok)
      .collect();

    // Flag same-IP / same-proxy isolation warnings
    let mut ip_counts: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    for a in &raw_list {
      if let Some(key) = a.proxy_exit_ip.as_ref().or(a.proxy_id.as_ref()) {
        *ip_counts.entry(key.clone()).or_insert(0) += 1;
      }
    }
    for a in &mut raw_list {
      if let Some(key) = a.proxy_exit_ip.as_ref().or(a.proxy_id.as_ref()) {
        if ip_counts.get(key).copied().unwrap_or(0) > 1 {
          a.same_ip_warning = true;
        }
      }
    }
    Ok(raw_list)
  }

  pub fn create_account(
    &self,
    alias: &str,
    cookie: &str,
    proxy_id: Option<String>,
    auto_approve: bool,
  ) -> Result<AccountView, String> {
    let id = Uuid::new_v4().hyphenated().to_string();
    let thread_id = Uuid::new_v4().hyphenated().to_string();
    let enc = encrypt_secret(&self.master_key, cookie.trim())?;
    let now = now_ms();
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    conn
      .execute(
        "INSERT INTO accounts(id, alias, provider, cookie_enc, cookie_version, proxy_id, status, mode, active_thread_id, auto_approve, created_at_ms, updated_at_ms)
         VALUES(?1, ?2, 'muse', ?3, 1, ?4, 'unknown', 'protocol', ?5, ?6, ?7, ?7)",
        params![
          id,
          alias.trim(),
          enc,
          proxy_id,
          thread_id,
          if auto_approve { 1 } else { 0 },
          now as i64
        ],
      )
      .map_err(|e| e.to_string())?;
    conn
      .execute(
        "INSERT INTO threads(id, account_id, title, muse_session_id, is_main, created_at_ms, updated_at_ms)
         VALUES(?1, ?2, '主会话', NULL, 1, ?3, ?3)",
        params![thread_id, id, now as i64],
      )
      .map_err(|e| e.to_string())?;
    drop(conn);
    self
      .list_accounts()?
      .into_iter()
      .find(|a| a.id == id)
      .ok_or_else(|| "account not found".to_string())
  }

  pub fn update_account(
    &self,
    id: &str,
    alias: Option<&str>,
    cookie: Option<&str>,
    proxy_id: Option<Option<&str>>,
    mode: Option<&str>,
    auto_approve: Option<bool>,
  ) -> Result<AccountView, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let now = now_ms() as i64;
    if let Some(a) = alias {
      conn
        .execute(
          "UPDATE accounts SET alias = ?1, updated_at_ms = ?2 WHERE id = ?3",
          params![a.trim(), now, id],
        )
        .map_err(|e| e.to_string())?;
    }
    if let Some(c) = cookie {
      let enc = encrypt_secret(&self.master_key, c.trim())?;
      conn
        .execute(
          "UPDATE accounts SET cookie_enc = ?1, cookie_version = cookie_version + 1, updated_at_ms = ?2 WHERE id = ?3",
          params![enc, now, id],
        )
        .map_err(|e| e.to_string())?;
    }
    if let Some(p_opt) = proxy_id {
      conn
        .execute(
          "UPDATE accounts SET proxy_id = ?1, updated_at_ms = ?2 WHERE id = ?3",
          params![p_opt, now, id],
        )
        .map_err(|e| e.to_string())?;
    }
    if let Some(m) = mode {
      if matches!(m, "protocol" | "web") {
        conn
          .execute(
            "UPDATE accounts SET mode = ?1, updated_at_ms = ?2 WHERE id = ?3",
            params![m, now, id],
          )
          .map_err(|e| e.to_string())?;
      }
    }
    if let Some(aa) = auto_approve {
      conn
        .execute(
          "UPDATE accounts SET auto_approve = ?1, updated_at_ms = ?2 WHERE id = ?3",
          params![if aa { 1 } else { 0 }, now, id],
        )
        .map_err(|e| e.to_string())?;
    }
    drop(conn);
    self
      .list_accounts()?
      .into_iter()
      .find(|a| a.id == id)
      .ok_or_else(|| "account not found".to_string())
  }

  pub fn update_account_health(
    &self,
    id: &str,
    status: &str,
    display_name: Option<&str>,
    quota: Option<&QuotaDetail>,
    last_error: Option<&str>,
  ) -> Result<(), String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let qjson = quota.and_then(|q| serde_json::to_string(q).ok());
    let now = now_ms() as i64;
    conn
      .execute(
        "UPDATE accounts
         SET status = ?1,
             display_name = COALESCE(?2, display_name),
             quota_json = COALESCE(?3, quota_json),
             last_keepalive_ms = ?4,
             last_error = ?5,
             updated_at_ms = ?4
         WHERE id = ?6",
        params![status, display_name, qjson, now, last_error, id],
      )
      .map_err(|e| e.to_string())?;
    Ok(())
  }

  pub fn get_account_secret(&self, id: &str) -> Result<Option<AccountSecretRow>, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let row: Option<(String, String, String, i64, Option<String>, Option<String>, i64, String)> = conn
      .query_row(
        "SELECT a.id, a.alias, a.cookie_enc, a.cookie_version, a.proxy_id, p.proxy_url_enc, a.auto_approve, a.status
         FROM accounts a
         LEFT JOIN proxies p ON p.id = a.proxy_id
         WHERE a.id = ?1 LIMIT 1",
        params![id],
        |r| {
          Ok((
            r.get(0)?,
            r.get(1)?,
            r.get(2)?,
            r.get(3)?,
            r.get(4)?,
            r.get(5)?,
            r.get(6)?,
            r.get(7)?,
          ))
        },
      )
      .optional()
      .map_err(|e| e.to_string())?;
    let Some((id, alias, c_enc, c_ver, proxy_id, p_enc, aa, status)) = row else {
      return Ok(None);
    };
    let cookie = decrypt_secret(&self.master_key, &c_enc)?;
    let proxy_url = match p_enc {
      Some(enc) if !enc.is_empty() => Some(decrypt_secret(&self.master_key, &enc)?),
      _ => None,
    };
    Ok(Some(AccountSecretRow {
      id,
      alias,
      cookie,
      cookie_version: c_ver as u64,
      proxy_id,
      proxy_url,
      auto_approve: aa != 0,
      status,
    }))
  }

  pub fn delete_account(&self, id: &str) -> Result<(), String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    conn
      .execute("DELETE FROM direct_messages WHERE account_id = ?1", params![id])
      .map_err(|e| e.to_string())?;
    conn
      .execute("DELETE FROM threads WHERE account_id = ?1", params![id])
      .map_err(|e| e.to_string())?;
    conn
      .execute("DELETE FROM accounts WHERE id = ?1", params![id])
      .map_err(|e| e.to_string())?;
    Ok(())
  }

  // ---------------- WebView Handoff Tickets ----------------

  pub fn issue_handoff_ticket(
    &self,
    account_id: &str,
    muse_url: &str,
  ) -> Result<HandoffTicketPayload, String> {
    let acc = self
      .get_account_secret(account_id)?
      .ok_or_else(|| "账号不存在".to_string())?;
    let ticket = format!("dhw_{}", random_token(24));
    let hash = sha256_hex(&ticket);
    let expires_at_ms = now_ms() + 30_000;
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let _ = conn.execute(
      "DELETE FROM handoff_tickets WHERE expires_at_ms < ?1 OR used = 1",
      params![now_ms() as i64],
    );
    conn
      .execute(
        "INSERT INTO handoff_tickets(ticket_hash, account_id, muse_url, expires_at_ms, used)
         VALUES(?1, ?2, ?3, ?4, 0)",
        params![hash, account_id, muse_url, expires_at_ms as i64],
      )
      .map_err(|e| e.to_string())?;
    let deep_link = format!("diehao://handoff?ticket={ticket}&account={account_id}");
    Ok(HandoffTicketPayload {
      ticket,
      expires_at_ms,
      account_id: acc.id,
      account_alias: acc.alias,
      muse_url: muse_url.to_string(),
      deep_link,
    })
  }

  pub fn redeem_handoff_ticket(&self, ticket: &str) -> Result<RedeemedHandoff, String> {
    let hash = sha256_hex(ticket.trim());
    let now = now_ms();
    let (account_id, muse_url): (String, String) = {
      let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
      let row: Option<(String, String, i64, i64)> = conn
        .query_row(
          "SELECT account_id, muse_url, expires_at_ms, used FROM handoff_tickets WHERE ticket_hash = ?1",
          params![hash],
          |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
        .map_err(|e| e.to_string())?;
      let Some((aid, url, exp, used)) = row else {
        return Err("无效的切换票据".to_string());
      };
      if used != 0 {
        return Err("切换票据已被使用（单次有效）".to_string());
      }
      if (exp as u64) < now {
        return Err("切换票据已过期（30 秒超时）".to_string());
      }
      conn
        .execute(
          "UPDATE handoff_tickets SET used = 1 WHERE ticket_hash = ?1",
          params![hash],
        )
        .map_err(|e| e.to_string())?;
      (aid, url)
    };
    let acc = self
      .get_account_secret(&account_id)?
      .ok_or_else(|| "账号不存在".to_string())?;
    Ok(RedeemedHandoff {
      account_id: acc.id,
      account_alias: acc.alias,
      cookie: acc.cookie,
      cookie_version: acc.cookie_version,
      proxy_url: acc.proxy_url,
      muse_url,
    })
  }

  // ---------------- Threads & Direct Messages ----------------

  pub fn list_threads(&self, account_id: &str) -> Result<Vec<ThreadView>, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let mut stmt = conn
      .prepare(
        "SELECT t.id, t.account_id, t.title, t.muse_session_id, t.is_main, t.updated_at_ms,
                (SELECT COUNT(*) FROM direct_messages m WHERE m.thread_id = t.id)
         FROM threads t
         WHERE t.account_id = ?1
         ORDER BY t.is_main DESC, t.updated_at_ms DESC",
      )
      .map_err(|e| e.to_string())?;
    let rows = stmt
      .query_map(params![account_id], |r| {
        let sid: Option<String> = r.get(3)?;
        let muse_url = sid
          .as_deref()
          .map(crate::protocol_muse::format_muse_session_thread_url)
          .unwrap_or_else(|| "https://muse.ai/".to_string());
        Ok(ThreadView {
          id: r.get(0)?,
          account_id: r.get(1)?,
          title: r.get(2)?,
          muse_session_id: sid,
          muse_url,
          is_main: r.get::<_, i64>(4)? != 0,
          updated_at_ms: r.get::<_, i64>(5)? as u64,
          message_count: r.get::<_, i64>(6)? as u64,
        })
      })
      .map_err(|e| e.to_string())?;
    Ok(rows.filter_map(Result::ok).collect())
  }

  pub fn create_thread(&self, account_id: &str, title: &str) -> Result<ThreadView, String> {
    let id = Uuid::new_v4().hyphenated().to_string();
    let now = now_ms();
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    conn
      .execute(
        "INSERT INTO threads(id, account_id, title, muse_session_id, is_main, created_at_ms, updated_at_ms)
         VALUES(?1, ?2, ?3, NULL, 0, ?4, ?4)",
        params![id, account_id, title.trim(), now as i64],
      )
      .map_err(|e| e.to_string())?;
    conn
      .execute(
        "UPDATE accounts SET active_thread_id = ?1, updated_at_ms = ?2 WHERE id = ?3",
        params![id, now as i64, account_id],
      )
      .map_err(|e| e.to_string())?;
    Ok(ThreadView {
      id,
      account_id: account_id.to_string(),
      title: title.trim().to_string(),
      muse_session_id: None,
      muse_url: "https://muse.ai/".to_string(),
      is_main: false,
      message_count: 0,
      updated_at_ms: now,
    })
  }

  pub fn set_thread_muse_session(&self, thread_id: &str, session_id: &str) -> Result<(), String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    conn
      .execute(
        "UPDATE threads SET muse_session_id = ?1, updated_at_ms = ?2 WHERE id = ?3",
        params![session_id.trim(), now_ms() as i64, thread_id],
      )
      .map_err(|e| e.to_string())?;
    Ok(())
  }

  pub fn get_thread(&self, thread_id: &str) -> Result<Option<ThreadView>, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let row = conn
      .query_row(
        "SELECT t.id, t.account_id, t.title, t.muse_session_id, t.is_main, t.updated_at_ms,
                (SELECT COUNT(*) FROM direct_messages m WHERE m.thread_id = t.id)
         FROM threads t WHERE t.id = ?1 LIMIT 1",
        params![thread_id],
        |r| {
          let sid: Option<String> = r.get(3)?;
          let muse_url = sid
            .as_deref()
            .map(crate::protocol_muse::format_muse_session_thread_url)
            .unwrap_or_else(|| "https://muse.ai/".to_string());
          Ok(ThreadView {
            id: r.get(0)?,
            account_id: r.get(1)?,
            title: r.get(2)?,
            muse_session_id: sid,
            muse_url,
            is_main: r.get::<_, i64>(4)? != 0,
            updated_at_ms: r.get::<_, i64>(5)? as u64,
            message_count: r.get::<_, i64>(6)? as u64,
          })
        },
      )
      .optional()
      .map_err(|e| e.to_string())?;
    Ok(row)
  }

  pub fn list_direct_messages(
    &self,
    thread_id: &str,
    limit: usize,
  ) -> Result<Vec<DirectMessageView>, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let mut stmt = conn
      .prepare(
        "SELECT id, thread_id, account_id, role, content, status, progress, media_json, pending_approval_json, note_actions_json, error, created_at_ms
         FROM direct_messages
         WHERE thread_id = ?1
         ORDER BY created_at_ms ASC
         LIMIT ?2",
      )
      .map_err(|e| e.to_string())?;
    let rows = stmt
      .query_map(params![thread_id, limit as i64], |r| {
        let media_s: String = r.get(7)?;
        let appr_s: Option<String> = r.get(8)?;
        let na_s: String = r.get(9)?;
        Ok(DirectMessageView {
          id: r.get(0)?,
          thread_id: r.get(1)?,
          account_id: r.get(2)?,
          role: r.get(3)?,
          content: r.get(4)?,
          status: r.get(5)?,
          progress: r.get(6)?,
          media: serde_json::from_str(&media_s).unwrap_or_default(),
          pending_approval: appr_s.and_then(|s| serde_json::from_str(&s).ok()),
          note_actions: serde_json::from_str(&na_s).unwrap_or_default(),
          error: r.get(10)?,
          created_at_ms: r.get::<_, i64>(11)? as u64,
        })
      })
      .map_err(|e| e.to_string())?;
    Ok(rows.filter_map(Result::ok).collect())
  }

  pub fn insert_direct_message(&self, msg: &DirectMessageView) -> Result<(), String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let media_s = serde_json::to_string(&msg.media).unwrap_or_else(|_| "[]".to_string());
    let appr_s = msg
      .pending_approval
      .as_ref()
      .and_then(|a| serde_json::to_string(a).ok());
    let na_s = serde_json::to_string(&msg.note_actions).unwrap_or_else(|_| "[]".to_string());
    conn
      .execute(
        "INSERT INTO direct_messages(id, thread_id, account_id, role, content, status, progress, media_json, pending_approval_json, note_actions_json, error, created_at_ms)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
        params![
          msg.id,
          msg.thread_id,
          msg.account_id,
          msg.role,
          msg.content,
          msg.status,
          msg.progress,
          media_s,
          appr_s,
          na_s,
          msg.error,
          msg.created_at_ms as i64
        ],
      )
      .map_err(|e| e.to_string())?;
    let _ = conn.execute(
      "UPDATE threads SET updated_at_ms = ?1 WHERE id = ?2",
      params![msg.created_at_ms as i64, msg.thread_id],
    );
    Ok(())
  }

  pub fn update_direct_message(
    &self,
    id: &str,
    content: Option<&str>,
    status: Option<&str>,
    progress: Option<Option<&str>>,
    media: Option<&[GroupMediaAttachment]>,
    pending_approval: Option<Option<&DirectApprovalRequest>>,
    note_actions: Option<&[String]>,
    error: Option<Option<&str>>,
  ) -> Result<(), String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    if let Some(c) = content {
      conn
        .execute(
          "UPDATE direct_messages SET content = ?1 WHERE id = ?2",
          params![c, id],
        )
        .map_err(|e| e.to_string())?;
    }
    if let Some(st) = status {
      conn
        .execute(
          "UPDATE direct_messages SET status = ?1 WHERE id = ?2",
          params![st, id],
        )
        .map_err(|e| e.to_string())?;
    }
    if let Some(p) = progress {
      conn
        .execute(
          "UPDATE direct_messages SET progress = ?1 WHERE id = ?2",
          params![p, id],
        )
        .map_err(|e| e.to_string())?;
    }
    if let Some(m) = media {
      let s = serde_json::to_string(m).unwrap_or_else(|_| "[]".to_string());
      conn
        .execute(
          "UPDATE direct_messages SET media_json = ?1 WHERE id = ?2",
          params![s, id],
        )
        .map_err(|e| e.to_string())?;
    }
    if let Some(pa) = pending_approval {
      let s = pa.and_then(|a| serde_json::to_string(a).ok());
      conn
        .execute(
          "UPDATE direct_messages SET pending_approval_json = ?1 WHERE id = ?2",
          params![s, id],
        )
        .map_err(|e| e.to_string())?;
    }
    if let Some(na) = note_actions {
      let s = serde_json::to_string(na).unwrap_or_else(|_| "[]".to_string());
      conn
        .execute(
          "UPDATE direct_messages SET note_actions_json = ?1 WHERE id = ?2",
          params![s, id],
        )
        .map_err(|e| e.to_string())?;
    }
    if let Some(err) = error {
      conn
        .execute(
          "UPDATE direct_messages SET error = ?1 WHERE id = ?2",
          params![err, id],
        )
        .map_err(|e| e.to_string())?;
    }
    Ok(())
  }

  pub fn get_direct_message(&self, id: &str) -> Result<Option<DirectMessageView>, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let row = conn
      .query_row(
        "SELECT id, thread_id, account_id, role, content, status, progress, media_json, pending_approval_json, note_actions_json, error, created_at_ms
         FROM direct_messages WHERE id = ?1 LIMIT 1",
        params![id],
        |r| {
          let media_s: String = r.get(7)?;
          let appr_s: Option<String> = r.get(8)?;
          let na_s: String = r.get(9)?;
          Ok(DirectMessageView {
            id: r.get(0)?,
            thread_id: r.get(1)?,
            account_id: r.get(2)?,
            role: r.get(3)?,
            content: r.get(4)?,
            status: r.get(5)?,
            progress: r.get(6)?,
            media: serde_json::from_str(&media_s).unwrap_or_default(),
            pending_approval: appr_s.and_then(|s| serde_json::from_str(&s).ok()),
            note_actions: serde_json::from_str(&na_s).unwrap_or_default(),
            error: r.get(10)?,
            created_at_ms: r.get::<_, i64>(11)? as u64,
          })
        },
      )
      .optional()
      .map_err(|e| e.to_string())?;
    Ok(row)
  }

  // ---------------- Self-Owned Assistants ----------------

  pub fn list_assistants(&self) -> Result<Vec<AssistantView>, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let mut stmt = conn
      .prepare(
        "SELECT id, name, kind, endpoint_url, api_key_enc, model, system_prompt, enabled, updated_at_ms
         FROM assistants ORDER BY updated_at_ms DESC",
      )
      .map_err(|e| e.to_string())?;
    let rows = stmt
      .query_map([], |r| {
        let enc: String = r.get(4)?;
        let raw = decrypt_secret(&self.master_key, &enc).unwrap_or_default();
        Ok(AssistantView {
          id: r.get(0)?,
          name: r.get(1)?,
          kind: r.get(2)?,
          endpoint_url: r.get(3)?,
          has_api_key: !raw.trim().is_empty(),
          api_key_preview: mask_secret(&raw),
          model: r.get(5)?,
          system_prompt: r.get(6)?,
          enabled: r.get::<_, i64>(7)? != 0,
          updated_at_ms: r.get::<_, i64>(8)? as u64,
        })
      })
      .map_err(|e| e.to_string())?;
    Ok(rows.filter_map(Result::ok).collect())
  }

  pub fn upsert_assistant(
    &self,
    id: Option<String>,
    name: &str,
    kind: &str,
    endpoint_url: &str,
    api_key: Option<&str>,
    model: &str,
    system_prompt: &str,
    enabled: bool,
  ) -> Result<AssistantView, String> {
    let aid = id.unwrap_or_else(|| Uuid::new_v4().hyphenated().to_string());
    let now = now_ms() as i64;
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let existing_enc: Option<String> = conn
      .query_row(
        "SELECT api_key_enc FROM assistants WHERE id = ?1",
        params![aid],
        |r| r.get(0),
      )
      .optional()
      .map_err(|e| e.to_string())?;
    let final_enc = match api_key {
      Some(k) if !k.trim().is_empty() => encrypt_secret(&self.master_key, k.trim())?,
      _ => existing_enc.unwrap_or_default(),
    };
    conn
      .execute(
        "INSERT INTO assistants(id, name, kind, endpoint_url, api_key_enc, model, system_prompt, enabled, updated_at_ms)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT(id) DO UPDATE SET
           name=excluded.name, kind=excluded.kind, endpoint_url=excluded.endpoint_url,
           api_key_enc=excluded.api_key_enc, model=excluded.model, system_prompt=excluded.system_prompt,
           enabled=excluded.enabled, updated_at_ms=excluded.updated_at_ms",
        params![
          aid,
          name.trim(),
          kind.trim(),
          endpoint_url.trim(),
          final_enc,
          model.trim(),
          system_prompt,
          if enabled { 1 } else { 0 },
          now
        ],
      )
      .map_err(|e| e.to_string())?;
    drop(conn);
    self
      .list_assistants()?
      .into_iter()
      .find(|a| a.id == aid)
      .ok_or_else(|| "assistant not found".to_string())
  }

  pub fn get_assistant_secret(&self, id: &str) -> Result<Option<AssistantSecretRow>, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let row: Option<(String, String, String, String, String, String, String)> = conn
      .query_row(
        "SELECT id, name, kind, endpoint_url, api_key_enc, model, system_prompt FROM assistants WHERE id = ?1",
        params![id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?)),
      )
      .optional()
      .map_err(|e| e.to_string())?;
    let Some((id, name, kind, endpoint_url, enc, model, system_prompt)) = row else {
      return Ok(None);
    };
    let api_key = decrypt_secret(&self.master_key, &enc)?;
    Ok(Some(AssistantSecretRow {
      id,
      name,
      kind,
      endpoint_url,
      api_key,
      model,
      system_prompt,
    }))
  }

  pub fn delete_assistant(&self, id: &str) -> Result<(), String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    conn
      .execute("DELETE FROM assistants WHERE id = ?1", params![id])
      .map_err(|e| e.to_string())?;
    Ok(())
  }

  // ---------------- Groups & Group Messages ----------------

  pub fn list_groups(&self) -> Result<Vec<GroupView>, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let mut stmt = conn
      .prepare("SELECT id, name, mode, members_json, system_prompt, updated_at_ms FROM groups ORDER BY updated_at_ms DESC")
      .map_err(|e| e.to_string())?;
    let rows = stmt
      .query_map([], |r| {
        let mj: String = r.get(3)?;
        Ok(GroupView {
          id: r.get(0)?,
          name: r.get(1)?,
          mode: r.get(2)?,
          members: serde_json::from_str(&mj).unwrap_or_default(),
          system_prompt: r.get(4)?,
          updated_at_ms: r.get::<_, i64>(5)? as u64,
        })
      })
      .map_err(|e| e.to_string())?;
    Ok(rows.filter_map(Result::ok).collect())
  }

  pub fn upsert_group(
    &self,
    id: Option<String>,
    name: &str,
    mode: &str,
    members: &[GroupMemberRef],
    system_prompt: &str,
  ) -> Result<GroupView, String> {
    let gid = id.unwrap_or_else(|| Uuid::new_v4().hyphenated().to_string());
    let now = now_ms();
    let mj = serde_json::to_string(members).unwrap_or_else(|_| "[]".to_string());
    let clean_mode = if mode == "roundtable" { "roundtable" } else { "directed" };
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    conn
      .execute(
        "INSERT INTO groups(id, name, mode, members_json, system_prompt, created_at_ms, updated_at_ms)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?6)
         ON CONFLICT(id) DO UPDATE SET
           name=excluded.name, mode=excluded.mode, members_json=excluded.members_json,
           system_prompt=excluded.system_prompt, updated_at_ms=excluded.updated_at_ms",
        params![gid, name.trim(), clean_mode, mj, system_prompt, now as i64],
      )
      .map_err(|e| e.to_string())?;
    Ok(GroupView {
      id: gid,
      name: name.trim().to_string(),
      mode: clean_mode.to_string(),
      members: members.to_vec(),
      system_prompt: system_prompt.to_string(),
      updated_at_ms: now,
    })
  }

  pub fn delete_group(&self, id: &str) -> Result<(), String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    conn
      .execute("DELETE FROM group_messages WHERE group_id = ?1", params![id])
      .map_err(|e| e.to_string())?;
    conn
      .execute("DELETE FROM groups WHERE id = ?1", params![id])
      .map_err(|e| e.to_string())?;
    Ok(())
  }

  pub fn list_group_messages(&self, group_id: &str, limit: usize) -> Result<Vec<GroupMessageView>, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let mut stmt = conn
      .prepare(
        "SELECT id, group_id, role, sender_kind, sender_id, sender_name, content, status, progress,
                targets_json, pending_approval_json, note_actions_json, error, created_at_ms
         FROM group_messages WHERE group_id = ?1 ORDER BY created_at_ms ASC LIMIT ?2",
      )
      .map_err(|e| e.to_string())?;
    let rows = stmt
      .query_map(params![group_id, limit as i64], |r| {
        let t_s: String = r.get(9)?;
        let pa_s: Option<String> = r.get(10)?;
        let na_s: String = r.get(11)?;
        Ok(GroupMessageView {
          id: r.get(0)?,
          group_id: r.get(1)?,
          role: r.get(2)?,
          sender_kind: r.get(3)?,
          sender_id: r.get(4)?,
          sender_name: r.get(5)?,
          content: r.get(6)?,
          status: r.get(7)?,
          progress: r.get(8)?,
          targets: serde_json::from_str(&t_s).unwrap_or_default(),
          pending_approval: pa_s.and_then(|s| serde_json::from_str(&s).ok()),
          note_actions: serde_json::from_str(&na_s).unwrap_or_default(),
          error: r.get(12)?,
          created_at_ms: r.get::<_, i64>(13)? as u64,
        })
      })
      .map_err(|e| e.to_string())?;
    Ok(rows.filter_map(Result::ok).collect())
  }

  pub fn insert_group_message(&self, msg: &GroupMessageView) -> Result<(), String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let t_s = serde_json::to_string(&msg.targets).unwrap_or_else(|_| "[]".to_string());
    let pa_s = msg
      .pending_approval
      .as_ref()
      .and_then(|a| serde_json::to_string(a).ok());
    let na_s = serde_json::to_string(&msg.note_actions).unwrap_or_else(|_| "[]".to_string());
    conn
      .execute(
        "INSERT INTO group_messages(id, group_id, role, sender_kind, sender_id, sender_name, content, status, progress, targets_json, pending_approval_json, note_actions_json, error, created_at_ms)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
        params![
          msg.id,
          msg.group_id,
          msg.role,
          msg.sender_kind,
          msg.sender_id,
          msg.sender_name,
          msg.content,
          msg.status,
          msg.progress,
          t_s,
          pa_s,
          na_s,
          msg.error,
          msg.created_at_ms as i64
        ],
      )
      .map_err(|e| e.to_string())?;
    let _ = conn.execute(
      "UPDATE groups SET updated_at_ms = ?1 WHERE id = ?2",
      params![msg.created_at_ms as i64, msg.group_id],
    );
    Ok(())
  }

  pub fn update_group_message(
    &self,
    id: &str,
    content: Option<&str>,
    status: Option<&str>,
    progress: Option<Option<&str>>,
    pending_approval: Option<Option<&DirectApprovalRequest>>,
    note_actions: Option<&[String]>,
    error: Option<Option<&str>>,
  ) -> Result<(), String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    if let Some(c) = content {
      conn
        .execute("UPDATE group_messages SET content = ?1 WHERE id = ?2", params![c, id])
        .map_err(|e| e.to_string())?;
    }
    if let Some(st) = status {
      conn
        .execute("UPDATE group_messages SET status = ?1 WHERE id = ?2", params![st, id])
        .map_err(|e| e.to_string())?;
    }
    if let Some(p) = progress {
      conn
        .execute("UPDATE group_messages SET progress = ?1 WHERE id = ?2", params![p, id])
        .map_err(|e| e.to_string())?;
    }
    if let Some(pa) = pending_approval {
      let s = pa.and_then(|a| serde_json::to_string(a).ok());
      conn
        .execute(
          "UPDATE group_messages SET pending_approval_json = ?1 WHERE id = ?2",
          params![s, id],
        )
        .map_err(|e| e.to_string())?;
    }
    if let Some(na) = note_actions {
      let s = serde_json::to_string(na).unwrap_or_else(|_| "[]".to_string());
      conn
        .execute(
          "UPDATE group_messages SET note_actions_json = ?1 WHERE id = ?2",
          params![s, id],
        )
        .map_err(|e| e.to_string())?;
    }
    if let Some(err) = error {
      conn
        .execute("UPDATE group_messages SET error = ?1 WHERE id = ?2", params![err, id])
        .map_err(|e| e.to_string())?;
    }
    Ok(())
  }

  // ---------------- AI-Native Shared Notes (FTS5 + Revisions + Section Patch) ----------------

  fn sync_note_fts_locked(conn: &Connection, note: &CloudNoteView) -> Result<(), String> {
    let _ = conn.execute("DELETE FROM notes_fts WHERE note_id = ?1", params![note.id]);
    conn
      .execute(
        "INSERT INTO notes_fts(note_id, title, content, tags) VALUES(?1, ?2, ?3, ?4)",
        params![note.id, note.title, note.content, note.tags.join(" ")],
      )
      .map_err(|e| format!("fts index update: {e}"))?;
    Ok(())
  }

  fn push_note_revision_locked(
    conn: &Connection,
    note: &CloudNoteView,
    editor: &str,
    summary: &str,
  ) -> Result<(), String> {
    let rev_id = Uuid::new_v4().hyphenated().to_string();
    conn
      .execute(
        "INSERT INTO note_revisions(id, note_id, version, title, content, editor, summary, created_at_ms)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
          rev_id,
          note.id,
          note.version as i64,
          note.title,
          note.content,
          editor,
          summary,
          note.updated_at_ms as i64
        ],
      )
      .map_err(|e| e.to_string())?;
    // Keep last 40 revisions per note
    let _ = conn.execute(
      "DELETE FROM note_revisions WHERE note_id = ?1 AND id NOT IN (
         SELECT id FROM note_revisions WHERE note_id = ?1 ORDER BY version DESC LIMIT 40
       )",
      params![note.id],
    );
    Ok(())
  }

  pub fn list_notes(&self, query: Option<&str>) -> Result<Vec<CloudNoteView>, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let clean_q = query.map(str::trim).filter(|s| !s.is_empty());
    if let Some(q) = clean_q {
      // Combine FTS5 match + LIKE fallback for CJK partial substrings
      let like_pat = format!("%{q}%");
      let fts_query = q
        .split_whitespace()
        .map(|t| format!("\"{}\"*", t.replace('"', "")))
        .collect::<Vec<_>>()
        .join(" ");
      let mut stmt = conn
        .prepare(
          "SELECT id, title, content, tags_json, pinned, source_label, version, created_at_ms, updated_at_ms
           FROM notes
           WHERE id IN (SELECT note_id FROM notes_fts WHERE notes_fts MATCH ?1)
              OR title LIKE ?2 OR content LIKE ?2 OR tags_json LIKE ?2
           ORDER BY pinned DESC, updated_at_ms DESC
           LIMIT 100",
        )
        .map_err(|e| e.to_string())?;
      let rows = stmt
        .query_map(params![fts_query, like_pat], |r| {
          let tj: String = r.get(3)?;
          Ok(CloudNoteView {
            id: r.get(0)?,
            title: r.get(1)?,
            content: r.get(2)?,
            tags: serde_json::from_str(&tj).unwrap_or_default(),
            pinned: r.get::<_, i64>(4)? != 0,
            source_label: r.get(5)?,
            version: r.get::<_, i64>(6)? as u64,
            created_at_ms: r.get::<_, i64>(7)? as u64,
            updated_at_ms: r.get::<_, i64>(8)? as u64,
          })
        })
        .map_err(|e| e.to_string())?;
      return Ok(rows.filter_map(Result::ok).collect());
    }

    let mut stmt = conn
      .prepare(
        "SELECT id, title, content, tags_json, pinned, source_label, version, created_at_ms, updated_at_ms
         FROM notes ORDER BY pinned DESC, updated_at_ms DESC LIMIT 200",
      )
      .map_err(|e| e.to_string())?;
    let rows = stmt
      .query_map([], |r| {
        let tj: String = r.get(3)?;
        Ok(CloudNoteView {
          id: r.get(0)?,
          title: r.get(1)?,
          content: r.get(2)?,
          tags: serde_json::from_str(&tj).unwrap_or_default(),
          pinned: r.get::<_, i64>(4)? != 0,
          source_label: r.get(5)?,
          version: r.get::<_, i64>(6)? as u64,
          created_at_ms: r.get::<_, i64>(7)? as u64,
          updated_at_ms: r.get::<_, i64>(8)? as u64,
        })
      })
      .map_err(|e| e.to_string())?;
    Ok(rows.filter_map(Result::ok).collect())
  }

  pub fn list_notes_as_records(&self) -> Result<Vec<NoteRecord>, String> {
    Ok(
      self
        .list_notes(None)?
        .into_iter()
        .map(|n| NoteRecord {
          id: n.id,
          title: n.title,
          content: n.content,
          tags: n.tags,
          pinned: n.pinned,
          source_label: n.source_label,
          created_at_ms: n.created_at_ms,
          updated_at_ms: n.updated_at_ms,
        })
        .collect(),
    )
  }

  pub fn upsert_note(
    &self,
    id: Option<String>,
    title: &str,
    content: &str,
    tags: &[String],
    pinned: Option<bool>,
    source_label: Option<&str>,
    expected_version: Option<u64>,
    editor: &str,
    summary: &str,
  ) -> Result<CloudNoteView, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let now = now_ms();
    let clean_title = if title.trim().is_empty() {
      "未命名笔记"
    } else {
      title.trim()
    };
    let clean_tags: Vec<String> = tags
      .iter()
      .map(|t| t.trim().to_string())
      .filter(|t| !t.is_empty())
      .collect();
    let tj = serde_json::to_string(&clean_tags).unwrap_or_else(|_| "[]".to_string());

    if let Some(ref existing_id) = id {
      let existing: Option<(u64, u64, bool, Option<String>)> = conn
        .query_row(
          "SELECT version, created_at_ms, pinned, source_label FROM notes WHERE id = ?1",
          params![existing_id],
          |r| {
            Ok((
              r.get::<_, i64>(0)? as u64,
              r.get::<_, i64>(1)? as u64,
              r.get::<_, i64>(2)? != 0,
              r.get(3)?,
            ))
          },
        )
        .optional()
        .map_err(|e| e.to_string())?;
      if let Some((cur_ver, created_at, cur_pinned, cur_src)) = existing {
        if let Some(exp) = expected_version {
          if exp != cur_ver {
            return Err(format!(
              "笔记版本冲突（期望 v{exp}，当前已更新至 v{cur_ver}），请刷新后合并"
            ));
          }
        }
        let next_ver = cur_ver + 1;
        let final_pinned = pinned.unwrap_or(cur_pinned);
        let final_src = source_label.map(ToString::to_string).or(cur_src);
        conn
          .execute(
            "UPDATE notes SET title=?1, content=?2, tags_json=?3, pinned=?4, source_label=?5, version=?6, updated_at_ms=?7 WHERE id=?8",
            params![
              clean_title,
              content,
              tj,
              if final_pinned { 1 } else { 0 },
              final_src,
              next_ver as i64,
              now as i64,
              existing_id
            ],
          )
          .map_err(|e| e.to_string())?;
        let note = CloudNoteView {
          id: existing_id.clone(),
          title: clean_title.to_string(),
          content: content.to_string(),
          tags: clean_tags,
          pinned: final_pinned,
          source_label: final_src,
          version: next_ver,
          created_at_ms: created_at,
          updated_at_ms: now,
        };
        Self::sync_note_fts_locked(&conn, &note)?;
        Self::push_note_revision_locked(&conn, &note, editor, summary)?;
        return Ok(note);
      }
    }

    let nid = id.unwrap_or_else(|| Uuid::new_v4().hyphenated().to_string());
    let final_pinned = pinned.unwrap_or(false);
    let final_src = source_label.map(ToString::to_string);
    conn
      .execute(
        "INSERT INTO notes(id, title, content, tags_json, pinned, source_label, version, created_at_ms, updated_at_ms)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6, 1, ?7, ?7)",
        params![
          nid,
          clean_title,
          content,
          tj,
          if final_pinned { 1 } else { 0 },
          final_src,
          now as i64
        ],
      )
      .map_err(|e| e.to_string())?;
    let note = CloudNoteView {
      id: nid,
      title: clean_title.to_string(),
      content: content.to_string(),
      tags: clean_tags,
      pinned: final_pinned,
      source_label: final_src,
      version: 1,
      created_at_ms: now,
      updated_at_ms: now,
    };
    Self::sync_note_fts_locked(&conn, &note)?;
    Self::push_note_revision_locked(&conn, &note, editor, summary)?;
    Ok(note)
  }

  /// Section-level incremental patch so multiple assistants never overwrite each other's sections.
  pub fn patch_note_section(
    &self,
    note_id: &str,
    heading: &str,
    section_body: &str,
    editor: &str,
  ) -> Result<CloudNoteView, String> {
    let notes = self.list_notes(None)?;
    let existing = notes
      .into_iter()
      .find(|n| n.id == note_id)
      .ok_or_else(|| "未找到目标笔记".to_string())?;
    let target_h = heading.trim().trim_start_matches('#').trim();
    let lines: Vec<&str> = existing.content.lines().collect();
    let mut found_idx: Option<(usize, usize)> = None;
    for (idx, line) in lines.iter().enumerate() {
      let trimmed = line.trim();
      if trimmed.starts_with('#') {
        let level = trimmed.chars().take_while(|&c| c == '#').count();
        let text = trimmed[level..].trim();
        if text.eq_ignore_ascii_case(target_h) {
          found_idx = Some((idx, level));
          break;
        }
      }
    }
    let updated_content = if let Some((start_idx, level)) = found_idx {
      let mut end_idx = lines.len();
      for (i, line) in lines.iter().enumerate().skip(start_idx + 1) {
        let trimmed = line.trim();
        if trimmed.starts_with('#') {
          let lvl = trimmed.chars().take_while(|&c| c == '#').count();
          if lvl <= level {
            end_idx = i;
            break;
          }
        }
      }
      let mut out: Vec<String> = lines[..=start_idx].iter().map(|s| s.to_string()).collect();
      out.push(section_body.trim().to_string());
      out.push(String::new());
      out.extend(lines[end_idx..].iter().map(|s| s.to_string()));
      out.join("\n").trim_end().to_string()
    } else if existing.content.trim().is_empty() {
      format!("## {target_h}\n\n{}", section_body.trim())
    } else {
      format!(
        "{}\n\n## {target_h}\n\n{}",
        existing.content.trim_end(),
        section_body.trim()
      )
    };
    self.upsert_note(
      Some(existing.id),
      &existing.title,
      &updated_content,
      &existing.tags,
      Some(existing.pinned),
      existing.source_label.as_deref(),
      Some(existing.version),
      editor,
      &format!("增量更新章节「{target_h}」"),
    )
  }

  pub fn list_note_revisions(&self, note_id: &str) -> Result<Vec<NoteRevisionView>, String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    let mut stmt = conn
      .prepare(
        "SELECT id, note_id, version, title, content, editor, summary, created_at_ms
         FROM note_revisions WHERE note_id = ?1 ORDER BY version DESC LIMIT 40",
      )
      .map_err(|e| e.to_string())?;
    let rows = stmt
      .query_map(params![note_id], |r| {
        Ok(NoteRevisionView {
          id: r.get(0)?,
          note_id: r.get(1)?,
          version: r.get::<_, i64>(2)? as u64,
          title: r.get(3)?,
          content: r.get(4)?,
          editor: r.get(5)?,
          summary: r.get(6)?,
          created_at_ms: r.get::<_, i64>(7)? as u64,
        })
      })
      .map_err(|e| e.to_string())?;
    Ok(rows.filter_map(Result::ok).collect())
  }

  pub fn rollback_note(&self, note_id: &str, version: u64, editor: &str) -> Result<CloudNoteView, String> {
    let revs = self.list_note_revisions(note_id)?;
    let target = revs
      .into_iter()
      .find(|r| r.version == version)
      .ok_or_else(|| format!("未找到笔记版本 v{version}"))?;
    let cur = self
      .list_notes(None)?
      .into_iter()
      .find(|n| n.id == note_id)
      .ok_or_else(|| "笔记不存在".to_string())?;
    self.upsert_note(
      Some(note_id.to_string()),
      &target.title,
      &target.content,
      &cur.tags,
      Some(cur.pinned),
      cur.source_label.as_deref(),
      Some(cur.version),
      editor,
      &format!("回滚至历史版本 v{version}"),
    )
  }

  pub fn delete_note(&self, note_id: &str) -> Result<(), String> {
    let conn = self.conn.lock().map_err(|_| "db lock".to_string())?;
    conn
      .execute("DELETE FROM notes WHERE id = ?1", params![note_id])
      .map_err(|e| e.to_string())?;
    let _ = conn.execute("DELETE FROM notes_fts WHERE note_id = ?1", params![note_id]);
    let _ = conn.execute("DELETE FROM note_revisions WHERE note_id = ?1", params![note_id]);
    Ok(())
  }
}
