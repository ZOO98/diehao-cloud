// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Copyright (c) 2026 ZOO98
// Cloud Execution Engine:
// - Real Muse protocol streaming (Noise XX + Protobuf via protocol_muse.rs)
// - Multi-thread direct chat & remote approval resume
// - Multi-agent group orchestration (Muse + self-owned HTTP/DSH/Antigravity assistants)
// - Automatic note_action execution against SQLite FTS5 Shared Notes
// - Background Silent Keepalive Daemon (v0.10.0) + Tokyo ntfy alerting

use crate::db::{
  now_ms, AccountSecretRow, AssistantSecretRow, Database, DirectMessageView, GroupMessageView,
  GroupView,
};
use crate::note_agent;
use crate::ntfy::NtfyClient;
use crate::protocol_client::{DirectUploadAttachment, ProtocolOutcome};
use crate::protocol_muse;
use crate::storage::{AiNoteActionKind, DirectApprovalRequest};
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;
use uuid::Uuid;

#[derive(Clone)]
pub struct Orchestrator {
  pub db: Database,
  pub ntfy: NtfyClient,
  pub events_tx: broadcast::Sender<String>,
}

impl Orchestrator {
  pub fn new(db: Database, ntfy: NtfyClient, events_tx: broadcast::Sender<String>) -> Self {
    Self {
      db,
      ntfy,
      events_tx,
    }
  }

  pub fn emit(&self, event_type: &str, payload: Value) {
    let msg = json!({
      "type": event_type,
      "ts": now_ms(),
      "data": payload,
    })
    .to_string();
    let _ = self.events_tx.send(msg);
  }

  fn parse_proxy(raw: &Option<String>) -> Option<url::Url> {
    raw
      .as_deref()
      .map(str::trim)
      .filter(|s| !s.is_empty())
      .and_then(|s| url::Url::parse(s).ok())
  }

  fn build_note_context_prompt(&self) -> String {
    let Ok(notes) = self.db.list_notes_as_records() else {
      return String::new();
    };
    if notes.is_empty() {
      return String::new();
    }
    let idx = note_agent::build_note_index_prompt(&notes);
    if idx.trim().is_empty() {
      String::new()
    } else {
      format!("\n\n[共享笔记索引]\n{idx}\n如需创建、追加或更新笔记，可使用 ```note_action JSON 块。")
    }
  }

  pub fn execute_note_actions(&self, reply: &str, editor: &str) -> Vec<String> {
    let actions = note_agent::parse_note_actions(reply);
    if actions.is_empty() {
      return Vec::new();
    }
    let mut executed = Vec::new();
    let records = self.db.list_notes_as_records().unwrap_or_default();
    for act in actions {
      match act.kind {
        AiNoteActionKind::Create => {
          let title = act.title.as_deref().unwrap_or("助手笔记");
          let body = act.content.as_deref().unwrap_or("");
          let tags = act.tags.clone().unwrap_or_default();
          if let Ok(note) = self.db.upsert_note(
            None,
            title,
            body,
            &tags,
            act.pinned,
            Some(editor),
            None,
            editor,
            &format!("{editor} 创建笔记"),
          ) {
            executed.push(format!("已创建笔记《{}》", note.title));
            self.emit("note_updated", json!(note));
          }
        }
        AiNoteActionKind::Append => {
          if let Some(target) = note_agent::resolve_target_note(
            &records,
            act.note_id.as_deref(),
            act.title.as_deref(),
          ) {
            let add = act.content.as_deref().unwrap_or("").trim();
            let merged = if target.content.trim().is_empty() {
              add.to_string()
            } else {
              format!("{}\n\n{add}", target.content.trim_end())
            };
            let tags = act.tags.clone().unwrap_or_else(|| target.tags.clone());
            if let Ok(note) = self.db.upsert_note(
              Some(target.id.clone()),
              act.title.as_deref().unwrap_or(&target.title),
              &merged,
              &tags,
              act.pinned.or(Some(target.pinned)),
              Some(editor),
              None,
              editor,
              &format!("{editor} 追加内容"),
            ) {
              executed.push(format!("已追加笔记《{}》", note.title));
              self.emit("note_updated", json!(note));
            }
          }
        }
        AiNoteActionKind::Replace => {
          if let Some(target) = note_agent::resolve_target_note(
            &records,
            act.note_id.as_deref(),
            act.title.as_deref(),
          ) {
            let body = act.content.as_deref().unwrap_or(&target.content);
            let tags = act.tags.clone().unwrap_or_else(|| target.tags.clone());
            if let Ok(note) = self.db.upsert_note(
              Some(target.id.clone()),
              act.title.as_deref().unwrap_or(&target.title),
              body,
              &tags,
              act.pinned.or(Some(target.pinned)),
              Some(editor),
              None,
              editor,
              &format!("{editor} 更新正文"),
            ) {
              executed.push(format!("已更新笔记《{}》", note.title));
              self.emit("note_updated", json!(note));
            }
          }
        }
        AiNoteActionKind::Delete => {
          if let Some(target) = note_agent::resolve_target_note(
            &records,
            act.note_id.as_deref(),
            act.title.as_deref(),
          ) {
            if self.db.delete_note(&target.id).is_ok() {
              executed.push(format!("已删除笔记《{}》", target.title));
              self.emit("note_deleted", json!({ "id": target.id }));
            }
          }
        }
        AiNoteActionKind::Read => {
          if let Some(target) = note_agent::resolve_target_note(
            &records,
            act.note_id.as_deref(),
            act.title.as_deref(),
          ) {
            executed.push(format!("已读取笔记《{}》", target.title));
          }
        }
      }
    }
    executed
  }

  /// Run real `protocol_muse::fetch_account_status` + `auth_check` and update SQLite + push alert on expiry.
  pub async fn check_account_health(&self, account_id: &str, silent: bool) -> Result<(), String> {
    let Some(acc) = self.db.get_account_secret(account_id)? else {
      return Err("账号不存在".to_string());
    };
    if acc.cookie.trim().is_empty() {
      self
        .db
        .update_account_health(account_id, "needs_auth", None, None, Some("未配置 Muse Cookie"))?;
      self.emit("account_updated", json!({ "id": account_id, "status": "needs_auth" }));
      return Ok(());
    }
    let proxy = Self::parse_proxy(&acc.proxy_url);
    let prev_status = acc.status.clone();
    match protocol_muse::fetch_account_status(proxy.as_ref(), &acc.cookie).await {
      ProtocolOutcome::Ok(st) => {
        self.db.update_account_health(
          account_id,
          "online",
          None,
          st.quota_detail.as_ref(),
          None,
        )?;
        self.emit(
          "account_updated",
          json!({ "id": account_id, "status": "online", "quota": st.quota_detail }),
        );
      }
      ProtocolOutcome::NeedsAuth(reason) => {
        self
          .db
          .update_account_health(account_id, "needs_auth", None, None, Some(&reason))?;
        self.emit(
          "account_updated",
          json!({ "id": account_id, "status": "needs_auth", "error": reason }),
        );
        if prev_status == "online" || !silent {
          self.ntfy.notify_async(
            format!("Muse 账号掉线预警 · {}", acc.alias),
            format!("登录态已失效，请点开切网页端重新登录：{reason}"),
            4,
            "warning,key",
            Some(format!("/?tab=accounts&account={account_id}")),
          );
        }
      }
      ProtocolOutcome::FallbackWebView(reason) => {
        self
          .db
          .update_account_health(account_id, "degraded", None, None, Some(&reason))?;
        self.emit(
          "account_updated",
          json!({ "id": account_id, "status": "degraded", "error": reason }),
        );
      }
      ProtocolOutcome::NeedsApproval { approval, .. } => {
        self.db.update_account_health(
          account_id,
          "online",
          None,
          None,
          Some(&format!("待审批: {}", approval.summary)),
        )?;
      }
    }
    Ok(())
  }

  /// Spawn background v0.10.0 Silent Login Keepalive daemon (every 30 minutes).
  pub fn spawn_keepalive_daemon(self: Arc<Self>) {
    tokio::spawn(async move {
      let mut interval = tokio::time::interval(Duration::from_secs(30 * 60));
      interval.tick().await; // skip immediate tick on startup
      loop {
        interval.tick().await;
        if let Ok(accounts) = self.db.list_accounts() {
          for acc in accounts {
            if acc.has_cookie {
              let _ = self.check_account_health(&acc.id, true).await;
              tokio::time::sleep(Duration::from_secs(3)).await;
            }
          }
        }
      }
    });
  }

  /// Send a direct message to a Muse account in a specific thread (main or independent thread).
  pub async fn send_direct_message(
    self: Arc<Self>,
    account_id: String,
    thread_id: String,
    prompt: String,
    include_notes: bool,
    attachments: Vec<DirectUploadAttachment>,
  ) -> Result<(DirectMessageView, DirectMessageView), String> {
    let acc = self
      .db
      .get_account_secret(&account_id)?
      .ok_or_else(|| "Muse 账号不存在".to_string())?;
    let thread = self
      .db
      .get_thread(&thread_id)?
      .ok_or_else(|| "目标会话线程不存在".to_string())?;

    let now = now_ms();
    let user_msg = DirectMessageView {
      id: Uuid::new_v4().hyphenated().to_string(),
      thread_id: thread_id.clone(),
      account_id: account_id.clone(),
      role: "user".to_string(),
      content: prompt.clone(),
      status: "done".to_string(),
      progress: None,
      media: Vec::new(),
      pending_approval: None,
      note_actions: Vec::new(),
      error: None,
      created_at_ms: now,
    };
    let assistant_msg = DirectMessageView {
      id: Uuid::new_v4().hyphenated().to_string(),
      thread_id: thread_id.clone(),
      account_id: account_id.clone(),
      role: "assistant".to_string(),
      content: String::new(),
      status: "streaming".to_string(),
      progress: Some("正在连接 Muse 协议通道…".to_string()),
      media: Vec::new(),
      pending_approval: None,
      note_actions: Vec::new(),
      error: None,
      created_at_ms: now + 1,
    };
    self.db.insert_direct_message(&user_msg)?;
    self.db.insert_direct_message(&assistant_msg)?;
    self.emit("direct_message", json!(user_msg));
    self.emit("direct_message", json!(assistant_msg));

    let full_prompt = if include_notes {
      format!("{prompt}{}", self.build_note_context_prompt())
    } else {
      prompt.clone()
    };

    let orch = Arc::clone(&self);
    let msg_id = assistant_msg.id.clone();
    let is_main = thread.is_main;
    let thread_title = thread.title.clone();
    let bound_url = thread.muse_session_id.as_deref().map(protocol_muse::format_muse_session_thread_url);

    tokio::spawn(async move {
      orch
        .run_muse_direct_turn(
          acc,
          thread_id,
          is_main,
          thread_title,
          bound_url,
          msg_id,
          full_prompt,
          attachments,
        )
        .await;
    });

    Ok((user_msg, assistant_msg))
  }

  async fn run_muse_direct_turn(
    &self,
    acc: AccountSecretRow,
    thread_id: String,
    is_main: bool,
    thread_title: String,
    bound_url: Option<String>,
    msg_id: String,
    full_prompt: String,
    attachments: Vec<DirectUploadAttachment>,
  ) {
    let proxy = Self::parse_proxy(&acc.proxy_url);
    let (prog_tx, mut prog_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let db_p = self.db.clone();
    let tx_p = self.events_tx.clone();
    let mid_p = msg_id.clone();
    let tid_p = thread_id.clone();
    let prog_task = tokio::spawn(async move {
      while let Some(delta) = prog_rx.recv().await {
        let _ = db_p.update_direct_message(&mid_p, Some(&delta), Some("streaming"), None, None, None, None, None);
        let _ = tx_p.send(
          json!({
            "type": "direct_delta",
            "ts": now_ms(),
            "data": { "id": mid_p, "threadId": tid_p, "content": delta }
          })
          .to_string(),
        );
      }
    });

    let aa_flag = AtomicBool::new(acc.auto_approve);
    let pick_fn = |req: &DirectApprovalRequest| -> Option<String> {
      req
        .options
        .iter()
        .find(|o| !o.destructive)
        .map(|o| o.decision.clone())
    };
    let inline_aa = if acc.auto_approve {
      Some(protocol_muse::MuseInlineAutoApprove {
        enabled: &aa_flag,
        max_rounds: 6,
        pick_decision: &pick_fn,
      })
    } else {
      None
    };

    let (outcome, new_thread_url) = if is_main {
      let out = protocol_muse::send_and_stream_reply_with_auto_approve(
        proxy.as_ref(),
        &acc.cookie,
        &full_prompt,
        &attachments,
        Some(prog_tx),
        inline_aa.as_ref(),
        None,
      )
      .await;
      (out, None)
    } else {
      protocol_muse::send_group_session_stream_reply_with_thread(
        &acc.id,
        &thread_title,
        bound_url.as_deref(),
        proxy.as_ref(),
        &acc.cookie,
        &full_prompt,
        &attachments,
        Some(prog_tx),
        inline_aa.as_ref(),
        None,
      )
      .await
    };
    let _ = prog_task.await;

    if let Some(ref tu) = new_thread_url {
      if let Some(sid) = protocol_muse::parse_muse_session_id_from_thread_url(tu) {
        let _ = self.db.set_thread_muse_session(&thread_id, &sid);
      }
    }

    match outcome {
      ProtocolOutcome::Ok(reply) => {
        if let Some(ref tu) = reply.thread_url {
          if let Some(sid) = protocol_muse::parse_muse_session_id_from_thread_url(tu) {
            let _ = self.db.set_thread_muse_session(&thread_id, &sid);
          }
        }
        let na = self.execute_note_actions(&reply.text, &acc.alias);
        let _ = self.db.update_direct_message(
          &msg_id,
          Some(&reply.text),
          Some("done"),
          Some(None),
          Some(&reply.media),
          Some(None),
          Some(&na),
          Some(None),
        );
        let _ = self.db.update_account_health(&acc.id, "online", None, None, None);
        if let Ok(Some(updated)) = self.db.get_direct_message(&msg_id) {
          self.emit("direct_message", json!(updated));
        }
        let preview: String = reply.text.chars().take(120).collect();
        self.ntfy.notify_async(
          format!("{} 已回复", acc.alias),
          preview,
          3,
          "speech_balloon",
          Some(format!("/?tab=chat&account={}&thread={thread_id}", acc.id)),
        );
      }
      ProtocolOutcome::NeedsApproval {
        partial_text,
        thread_url,
        approval,
      } => {
        if let Some(ref tu) = thread_url {
          if let Some(sid) = protocol_muse::parse_muse_session_id_from_thread_url(tu) {
            let _ = self.db.set_thread_muse_session(&thread_id, &sid);
          }
        }
        let _ = self.db.update_direct_message(
          &msg_id,
          Some(&partial_text),
          Some("waiting_approval"),
          Some(Some("等待人工审批…")),
          None,
          Some(Some(&approval)),
          None,
          Some(None),
        );
        if let Ok(Some(updated)) = self.db.get_direct_message(&msg_id) {
          self.emit("direct_message", json!(updated));
        }
        self.ntfy.notify_async(
          format!("⚠️ Muse 请求审批 · {}", acc.alias),
          approval.summary.clone(),
          5,
          "rotating_light,lock",
          Some(format!("/?tab=chat&account={}&thread={thread_id}", acc.id)),
        );
      }
      ProtocolOutcome::NeedsAuth(err) => {
        let _ = self
          .db
          .update_account_health(&acc.id, "needs_auth", None, None, Some(&err));
        let _ = self.db.update_direct_message(
          &msg_id,
          None,
          Some("needs_auth"),
          Some(None),
          None,
          None,
          None,
          Some(Some(&err)),
        );
        if let Ok(Some(updated)) = self.db.get_direct_message(&msg_id) {
          self.emit("direct_message", json!(updated));
        }
        self.ntfy.notify_async(
          format!("Muse 需重新登录 · {}", acc.alias),
          err,
          4,
          "key,warning",
          Some(format!("/?tab=accounts&account={}", acc.id)),
        );
      }
      ProtocolOutcome::FallbackWebView(err) => {
        let _ = self.db.update_direct_message(
          &msg_id,
          None,
          Some("error"),
          Some(None),
          None,
          None,
          None,
          Some(Some(&err)),
        );
        if let Ok(Some(updated)) = self.db.get_direct_message(&msg_id) {
          self.emit("direct_message", json!(updated));
        }
      }
    }
  }

  /// Resolve a pending Muse approval remotely (from phone PWA or PC) and resume streaming!
  pub async fn resolve_direct_approval(
    self: Arc<Self>,
    msg_id: String,
    decision: String,
  ) -> Result<DirectMessageView, String> {
    let msg = self
      .db
      .get_direct_message(&msg_id)?
      .ok_or_else(|| "消息不存在".to_string())?;
    let approval = msg
      .pending_approval
      .clone()
      .ok_or_else(|| "该消息没有待处理的审批请求".to_string())?;
    let acc = self
      .db
      .get_account_secret(&msg.account_id)?
      .ok_or_else(|| "账号不存在".to_string())?;
    let thread = self.db.get_thread(&msg.thread_id)?;
    let session_id = thread.and_then(|t| t.muse_session_id);

    self.db.update_direct_message(
      &msg_id,
      None,
      Some("streaming"),
      Some(Some("已提交审批，继续执行中…")),
      None,
      Some(None),
      None,
      Some(None),
    )?;
    let updated = self
      .db
      .get_direct_message(&msg_id)?
      .ok_or_else(|| "消息不存在".to_string())?;
    self.emit("direct_message", json!(updated));

    let orch = Arc::clone(&self);
    let tid = msg.thread_id.clone();
    tokio::spawn(async move {
      let proxy = Self::parse_proxy(&acc.proxy_url);
      let (prog_tx, mut prog_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
      let db_p = orch.db.clone();
      let tx_p = orch.events_tx.clone();
      let mid_p = msg_id.clone();
      let tid_p = tid.clone();
      let prog_task = tokio::spawn(async move {
        while let Some(delta) = prog_rx.recv().await {
          let _ = db_p.update_direct_message(&mid_p, Some(&delta), Some("streaming"), None, None, None, None, None);
          let _ = tx_p.send(
            json!({
              "type": "direct_delta",
              "ts": now_ms(),
              "data": { "id": mid_p, "threadId": tid_p, "content": delta }
            })
            .to_string(),
          );
        }
      });

      let out = protocol_muse::resolve_approval_and_resume_in_session_with_auto_approve(
        proxy.as_ref(),
        &acc.cookie,
        session_id.as_deref(),
        &approval.approval_id,
        &decision,
        approval.message_revision,
        approval.allow_always_scope.as_deref(),
        None,
        Some(prog_tx),
        None,
      )
      .await;
      let _ = prog_task.await;

      match out {
        ProtocolOutcome::Ok(reply) => {
          let na = orch.execute_note_actions(&reply.text, &acc.alias);
          let _ = orch.db.update_direct_message(
            &msg_id,
            Some(&reply.text),
            Some("done"),
            Some(None),
            Some(&reply.media),
            Some(None),
            Some(&na),
            Some(None),
          );
        }
        ProtocolOutcome::NeedsApproval {
          partial_text,
          approval: next_appr,
          ..
        } => {
          let _ = orch.db.update_direct_message(
            &msg_id,
            Some(&partial_text),
            Some("waiting_approval"),
            Some(Some("等待下一步审批…")),
            None,
            Some(Some(&next_appr)),
            None,
            Some(None),
          );
          orch.ntfy.notify_async(
            format!("⚠️ Muse 后续审批 · {}", acc.alias),
            next_appr.summary,
            5,
            "rotating_light",
            Some(format!("/?tab=chat&account={}&thread={tid}", acc.id)),
          );
        }
        ProtocolOutcome::NeedsAuth(err) | ProtocolOutcome::FallbackWebView(err) => {
          let _ = orch.db.update_direct_message(
            &msg_id,
            None,
            Some("error"),
            Some(None),
            None,
            None,
            None,
            Some(Some(&err)),
          );
        }
      }
      if let Ok(Some(final_msg)) = orch.db.get_direct_message(&msg_id) {
        orch.emit("direct_message", json!(final_msg));
      }
    });

    Ok(updated)
  }

  /// Send a multi-agent group message (supports Muse accounts + self-owned HTTP assistants).
  pub async fn send_group_message(
    self: Arc<Self>,
    group: GroupView,
    content: String,
    explicit_targets: Vec<String>,
  ) -> Result<(GroupMessageView, Vec<GroupMessageView>), String> {
    let now = now_ms();
    let mut target_members = Vec::new();
    if !explicit_targets.is_empty() {
      for m in &group.members {
        if explicit_targets.iter().any(|t| t == &m.id || t == &m.alias) {
          target_members.push(m.clone());
        }
      }
    } else {
      // Check @mentions in text
      for m in &group.members {
        if content.contains(&format!("@{}", m.alias)) {
          target_members.push(m.clone());
        }
      }
      // If none mentioned: in roundtable mode broadcast to all; in directed mode pick first member
      if target_members.is_empty() {
        if group.mode == "roundtable" {
          target_members = group.members.clone();
        } else if let Some(first) = group.members.first() {
          target_members.push(first.clone());
        }
      }
    }

    let user_msg = GroupMessageView {
      id: Uuid::new_v4().hyphenated().to_string(),
      group_id: group.id.clone(),
      role: "user".to_string(),
      sender_kind: "user".to_string(),
      sender_id: "owner".to_string(),
      sender_name: "我".to_string(),
      content: content.clone(),
      status: "done".to_string(),
      progress: None,
      targets: target_members.iter().map(|m| m.alias.clone()).collect(),
      pending_approval: None,
      note_actions: Vec::new(),
      error: None,
      created_at_ms: now,
    };
    self.db.insert_group_message(&user_msg)?;
    self.emit("group_message", json!(user_msg));

    // Recent group context
    let recent = self.db.list_group_messages(&group.id, 12).unwrap_or_default();
    let mut ctx_lines = Vec::new();
    for m in recent.iter().rev().take(8).rev() {
      if m.id != user_msg.id && !m.content.trim().is_empty() {
        let snippet: String = m.content.chars().take(600).collect();
        ctx_lines.push(format!("[{}]: {}", m.sender_name, snippet));
      }
    }
    let note_ctx = self.build_note_context_prompt();
    let mut placeholders = Vec::new();

    for (i, member) in target_members.into_iter().enumerate() {
      let reply_msg = GroupMessageView {
        id: Uuid::new_v4().hyphenated().to_string(),
        group_id: group.id.clone(),
        role: "assistant".to_string(),
        sender_kind: member.kind.clone(),
        sender_id: member.id.clone(),
        sender_name: member.alias.clone(),
        content: String::new(),
        status: "streaming".to_string(),
        progress: Some("思考中…".to_string()),
        targets: Vec::new(),
        pending_approval: None,
        note_actions: Vec::new(),
        error: None,
        created_at_ms: now + 1 + i as u64,
      };
      self.db.insert_group_message(&reply_msg)?;
      self.emit("group_message", json!(reply_msg));
      placeholders.push(reply_msg.clone());

      let orch = Arc::clone(&self);
      let g_name = group.name.clone();
      let g_sys = group.system_prompt.clone();
      let g_id = group.id.clone();
      let user_text = content.clone();
      let hist_block = ctx_lines.join("\n");
      let note_block = note_ctx.clone();
      let mid = reply_msg.id.clone();

      tokio::spawn(async move {
        let prompt = format!(
          "{}\n[群聊: {} | 你的身份: {}]\n{}\n[当前消息]\n{}{}",
          g_sys,
          g_name,
          member.alias,
          if hist_block.is_empty() {
            String::new()
          } else {
            format!("[近期对话]\n{hist_block}\n")
          },
          user_text,
          note_block
        );
        if member.kind == "muse" {
          if let Ok(Some(acc)) = orch.db.get_account_secret(&member.id) {
            let proxy = Self::parse_proxy(&acc.proxy_url);
            let (ptx, mut prx) = tokio::sync::mpsc::unbounded_channel::<String>();
            let db_p = orch.db.clone();
            let ev_p = orch.events_tx.clone();
            let mid_p = mid.clone();
            let gid_p = g_id.clone();
            let pt = tokio::spawn(async move {
              while let Some(d) = prx.recv().await {
                let _ = db_p.update_group_message(&mid_p, Some(&d), Some("streaming"), None, None, None, None);
                let _ = ev_p.send(
                  json!({ "type": "group_delta", "ts": now_ms(), "data": { "id": mid_p, "groupId": gid_p, "content": d } })
                    .to_string(),
                );
              }
            });
            let (out, _) = protocol_muse::send_group_session_stream_reply_with_thread(
              &acc.id,
              &g_name,
              None,
              proxy.as_ref(),
              &acc.cookie,
              &prompt,
              &[],
              Some(ptx),
              None,
              None,
            )
            .await;
            let _ = pt.await;
            match out {
              ProtocolOutcome::Ok(r) => {
                let na = orch.execute_note_actions(&r.text, &member.alias);
                let _ = orch.db.update_group_message(
                  &mid,
                  Some(&r.text),
                  Some("done"),
                  Some(None),
                  Some(None),
                  Some(&na),
                  Some(None),
                );
              }
              ProtocolOutcome::NeedsApproval { partial_text, approval, .. } => {
                let _ = orch.db.update_group_message(
                  &mid,
                  Some(&partial_text),
                  Some("waiting_approval"),
                  Some(Some("等待审批…")),
                  Some(Some(&approval)),
                  None,
                  Some(None),
                );
                orch.ntfy.notify_async(
                  format!("⚠️ 群聊审批 · {} ({})", member.alias, g_name),
                  approval.summary,
                  5,
                  "rotating_light",
                  Some(format!("/?tab=groups&group={g_id}")),
                );
              }
              ProtocolOutcome::NeedsAuth(e) | ProtocolOutcome::FallbackWebView(e) => {
                let _ = orch.db.update_group_message(&mid, None, Some("error"), Some(None), None, None, Some(Some(&e)));
              }
            }
          } else {
            let _ = orch.db.update_group_message(&mid, None, Some("error"), Some(None), None, None, Some(Some("未找到 Muse 账号")));
          }
        } else if let Ok(Some(ast)) = orch.db.get_assistant_secret(&member.id) {
          match orch.call_external_assistant(&ast, &prompt, &mid, &g_id).await {
            Ok(reply_text) => {
              let na = orch.execute_note_actions(&reply_text, &ast.name);
              let _ = orch.db.update_group_message(
                &mid,
                Some(&reply_text),
                Some("done"),
                Some(None),
                None,
                Some(&na),
                Some(None),
              );
            }
            Err(e) => {
              let _ = orch.db.update_group_message(&mid, None, Some("error"), Some(None), None, None, Some(Some(&e)));
            }
          }
        } else {
          let _ = orch.db.update_group_message(&mid, None, Some("error"), Some(None), None, None, Some(Some("未找到自有助手配置")));
        }

        if let Ok(msgs) = orch.db.list_group_messages(&g_id, 200) {
          if let Some(m) = msgs.into_iter().find(|x| x.id == mid) {
            orch.emit("group_message", json!(m));
          }
        }
      });
    }

    Ok((user_msg, placeholders))
  }

  async fn call_external_assistant(
    &self,
    ast: &AssistantSecretRow,
    prompt: &str,
    msg_id: &str,
    group_id: &str,
  ) -> Result<String, String> {
    let client = crate::platform::new_reqwest_client_builder()
      .timeout(Duration::from_secs(180))
      .build()
      .map_err(|e| format!("http client: {e}"))?;
    let endpoint = ast.endpoint_url.trim().trim_end_matches('/');
    let url = if endpoint.ends_with("/chat/completions") || ast.kind == "webhook" {
      endpoint.to_string()
    } else if endpoint.ends_with("/v1") {
      format!("{endpoint}/chat/completions")
    } else {
      format!("{endpoint}/v1/chat/completions")
    };

    let mut messages = Vec::new();
    if !ast.system_prompt.trim().is_empty() {
      messages.push(json!({"role": "system", "content": ast.system_prompt.trim()}));
    }
    messages.push(json!({"role": "user", "content": prompt}));

    let body = json!({
      "model": if ast.model.trim().is_empty() { "default" } else { ast.model.trim() },
      "stream": true,
      "messages": messages,
    });
    let mut req = client.post(&url).json(&body);
    if !ast.api_key.trim().is_empty() {
      req = req.bearer_auth(ast.api_key.trim());
    }
    let resp = req.send().await.map_err(|e| format!("请求助手失败: {e}"))?;
    if !resp.status().is_success() {
      let st = resp.status();
      let txt = resp.text().await.unwrap_or_default();
      return Err(format!("助手返回 HTTP {st}: {txt}"));
    }

    let ctype = resp
      .headers()
      .get(reqwest::header::CONTENT_TYPE)
      .and_then(|v| v.to_str().ok())
      .unwrap_or("")
      .to_ascii_lowercase();
    if !ctype.contains("text/event-stream") {
      let v: Value = resp.json().await.map_err(|e| format!("解析助手 JSON 失败: {e}"))?;
      let text = v
        .pointer("/choices/0/message/content")
        .or_else(|| v.get("reply"))
        .or_else(|| v.get("content"))
        .and_then(|x| x.as_str())
        .unwrap_or("")
        .to_string();
      return Ok(text);
    }

    let mut acc = String::new();
    let mut buf = String::new();
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
      let bytes = chunk.map_err(|e| format!("读取流失败: {e}"))?;
      buf.push_str(&String::from_utf8_lossy(&bytes));
      while let Some(pos) = buf.find('\n') {
        let line = buf[..pos].trim().to_string();
        buf.drain(..=pos);
        if let Some(data) = line.strip_prefix("data:") {
          let d = data.trim();
          if d == "[DONE]" {
            break;
          }
          if let Ok(v) = serde_json::from_str::<Value>(d) {
            if let Some(delta) = v.pointer("/choices/0/delta/content").and_then(|x| x.as_str()) {
              acc.push_str(delta);
              let _ = self.events_tx.send(
                json!({ "type": "group_delta", "ts": now_ms(), "data": { "id": msg_id, "groupId": group_id, "content": acc } })
                  .to_string(),
              );
            }
          }
        }
      }
    }
    Ok(acc)
  }
}
