import "./styles.css";
import {
  AccountView,
  apiFetch,
  AssistantView,
  AuthStatus,
  BrowserBridgeStatus,
  CloudNoteView,
  connectEventSocket,
  DeviceInfo,
  DirectMessageView,
  getToken,
  GroupMemberRef,
  GroupMessageView,
  GroupView,
  HandoffTicket,
  NoteRevisionView,
  ProxyView,
  setToken,
  ThreadView,
} from "./api";
import { escapeHtml, renderMarkdown } from "./markdown";

type TabId = "accounts" | "chat" | "groups" | "notes" | "control";

interface AppModel {
  auth: AuthStatus | null;
  wsOnline: boolean;
  tab: TabId;
  viewMode: "auto" | "desktop" | "mobile";
  accounts: AccountView[];
  proxies: ProxyView[];
  assistants: AssistantView[];
  groups: GroupView[];
  notes: CloudNoteView[];
  devices: DeviceInfo[];
  bridge: BrowserBridgeStatus | null;
  expandedAccounts: Set<string>;
  accountFilter: "all" | "protocol" | "web" | "warn";
  accountSearch: string;
  // Chat
  selectedAccountId: string;
  threads: ThreadView[];
  selectedThreadId: string;
  directMessages: DirectMessageView[];
  directDraft: string;
  directIncludeNotes: boolean;
  // Group
  selectedGroupId: string;
  groupMessages: GroupMessageView[];
  groupDraft: string;
  // Notes
  noteSearch: string;
  selectedNoteId: string;
  noteDraftTitle: string;
  noteDraftTags: string;
  noteDraftContent: string;
  noteDraftPinned: boolean;
  noteRevisions: NoteRevisionView[];
  showRevisions: boolean;
  // Modal & Toast
  modal: null | { kind: string; data?: any };
  toast: null | { text: string; err?: boolean };
  needTotp: boolean;
  totpSetup: null | { secret: string; otpauthUrl: string };
}

const state: AppModel = {
  auth: null,
  wsOnline: false,
  tab: "accounts",
  viewMode: (localStorage.getItem("diehao_view_mode") as any) || "auto",
  accounts: [],
  proxies: [],
  assistants: [],
  groups: [],
  notes: [],
  devices: [],
  bridge: null,
  expandedAccounts: new Set(),
  accountFilter: (localStorage.getItem("diehao_acc_filter") as any) || "all",
  accountSearch: "",
  selectedAccountId: "",
  threads: [],
  selectedThreadId: "",
  directMessages: [],
  directDraft: "",
  directIncludeNotes: true,
  selectedGroupId: "",
  groupMessages: [],
  groupDraft: "",
  noteSearch: "",
  selectedNoteId: "",
  noteDraftTitle: "",
  noteDraftTags: "",
  noteDraftContent: "",
  noteDraftPinned: false,
  noteRevisions: [],
  showRevisions: false,
  modal: null,
  toast: null,
  needTotp: false,
  totpSetup: null,
};

let stopWs: (() => void) | null = null;
let toastTimer: number | null = null;

function showToast(text: string, err = false) {
  state.toast = { text, err };
  render();
  if (toastTimer !== null) clearTimeout(toastTimer);
  toastTimer = window.setTimeout(() => {
    state.toast = null;
    render();
  }, 3400);
}

function applyViewportMode() {
  const isCoarse = window.matchMedia("(pointer: coarse)").matches;
  const isMobileUa = /Android|iPhone|iPad|Mobile/i.test(navigator.userAgent);
  const autoMobile = window.innerWidth <= 768 || (isCoarse && window.innerWidth <= 1024);
  const effectiveMobile =
    state.viewMode === "mobile" || (state.viewMode === "auto" && autoMobile);
  document.documentElement.setAttribute("data-view", effectiveMobile ? "mobile" : "desktop");
  // Compensate mobile browser "Desktop site" (~980px layout viewport)
  if (effectiveMobile && isMobileUa && window.innerWidth > 768 && window.screen.width < 600) {
    const scale = Math.min(2.2, Math.max(1, window.innerWidth / window.screen.width));
    (document.documentElement.style as any).zoom = String(scale.toFixed(2));
  } else {
    (document.documentElement.style as any).zoom = "";
  }
}

function fmtRelTime(ms?: number | null): string {
  if (!ms) return "正常";
  const diff = Math.max(0, Date.now() - ms);
  const sec = Math.floor(diff / 1000);
  if (sec < 60) return "刚刚";
  const min = Math.floor(sec / 60);
  if (min < 60) return `${min} 分钟前`;
  const hr = Math.floor(min / 60);
  if (hr < 24) return `${hr} 小时前`;
  return `${Math.floor(hr / 24)} 天前`;
}

function accountHealthInfo(acc: AccountView): { label: string; cls: string } {
  // AGY zero-noise policy: default healthy unless explicit error/needs_auth
  if (acc.status === "needs_auth") return { label: "需重登", cls: "err" };
  if (acc.status === "degraded") return { label: "建议切网页", cls: "warn" };
  if (!acc.hasCookie) return { label: "待导入 CK", cls: "muted" };
  return { label: "正常", cls: "" };
}

async function bootstrap() {
  applyViewportMode();
  window.addEventListener("resize", () => {
    applyViewportMode();
    render();
  });

  if ("serviceWorker" in navigator) {
    navigator.serviceWorker.register("/sw.js").catch(() => {});
  }

  // Deep-link params from ntfy notification click
  const qs = new URLSearchParams(location.search);
  const qTab = qs.get("tab") as TabId | null;
  if (qTab && ["accounts", "chat", "groups", "notes", "control"].includes(qTab)) {
    state.tab = qTab;
  }

  try {
    state.auth = await apiFetch<AuthStatus>("/api/v1/auth/status");
  } catch (e: any) {
    showToast(`无法连接云端核心：${e.message}`, true);
  }

  if (state.auth?.authenticated) {
    await loadAllData(qs.get("account") || undefined, qs.get("thread") || undefined, qs.get("group") || undefined);
    startRealtime();
  }
  render();
}

function startRealtime() {
  stopWs?.();
  stopWs = connectEventSocket(
    (ev) => {
      if (ev.type === "direct_delta" && ev.data) {
        const m = state.directMessages.find((x) => x.id === ev.data.id);
        if (m) {
          m.content = ev.data.content;
          m.status = "streaming";
          render();
        }
      } else if (ev.type === "direct_message" && ev.data) {
        if (ev.data.threadId === state.selectedThreadId) {
          const idx = state.directMessages.findIndex((x) => x.id === ev.data.id);
          if (idx >= 0) state.directMessages[idx] = ev.data;
          else state.directMessages.push(ev.data);
          render();
        }
      } else if (ev.type === "group_delta" && ev.data) {
        const m = state.groupMessages.find((x) => x.id === ev.data.id);
        if (m) {
          m.content = ev.data.content;
          m.status = "streaming";
          render();
        }
      } else if (ev.type === "group_message" && ev.data) {
        if (ev.data.groupId === state.selectedGroupId) {
          const idx = state.groupMessages.findIndex((x) => x.id === ev.data.id);
          if (idx >= 0) state.groupMessages[idx] = ev.data;
          else state.groupMessages.push(ev.data);
          render();
        }
      } else if (ev.type === "note_updated" && ev.data) {
        const idx = state.notes.findIndex((n) => n.id === ev.data.id);
        if (idx >= 0) state.notes[idx] = ev.data;
        else state.notes.unshift(ev.data);
        if (state.selectedNoteId === ev.data.id) {
          syncNoteDraftFrom(ev.data);
        }
        render();
      } else if (ev.type === "note_deleted" && ev.data) {
        state.notes = state.notes.filter((n) => n.id !== ev.data.id);
        if (state.selectedNoteId === ev.data.id) state.selectedNoteId = "";
        render();
      } else if (ev.type === "account_updated") {
        void refreshAccounts();
      } else if (ev.type === "browser_bridge_changed") {
        void refreshControl();
      }
    },
    (online) => {
      state.wsOnline = online;
      render();
    }
  );
}

async function refreshAccounts() {
  const [accRes, prxRes] = await Promise.all([
    apiFetch<{ accounts: AccountView[] }>("/api/v1/accounts"),
    apiFetch<{ proxies: ProxyView[] }>("/api/v1/proxies"),
  ]);
  state.accounts = accRes.accounts || [];
  state.proxies = prxRes.proxies || [];
  render();
}

async function refreshControl() {
  const [astRes, devRes, brRes] = await Promise.all([
    apiFetch<{ assistants: AssistantView[] }>("/api/v1/assistants"),
    apiFetch<{ devices: DeviceInfo[] }>("/api/v1/auth/devices"),
    apiFetch<BrowserBridgeStatus>("/api/v1/browser-bridge/status"),
  ]);
  state.assistants = astRes.assistants || [];
  state.devices = devRes.devices || [];
  state.bridge = brRes;
  render();
}

async function loadAllData(prefAcc?: string, prefThread?: string, prefGroup?: string) {
  const [accRes, prxRes, astRes, grpRes, noteRes, devRes, brRes] = await Promise.all([
    apiFetch<{ accounts: AccountView[] }>("/api/v1/accounts"),
    apiFetch<{ proxies: ProxyView[] }>("/api/v1/proxies"),
    apiFetch<{ assistants: AssistantView[] }>("/api/v1/assistants"),
    apiFetch<{ groups: GroupView[] }>("/api/v1/groups"),
    apiFetch<{ notes: CloudNoteView[] }>("/api/v1/notes"),
    apiFetch<{ devices: DeviceInfo[] }>("/api/v1/auth/devices"),
    apiFetch<BrowserBridgeStatus>("/api/v1/browser-bridge/status"),
  ]);
  state.accounts = accRes.accounts || [];
  state.proxies = prxRes.proxies || [];
  state.assistants = astRes.assistants || [];
  state.groups = grpRes.groups || [];
  state.notes = noteRes.notes || [];
  state.devices = devRes.devices || [];
  state.bridge = brRes;

  if (state.accounts.length > 0) {
    state.selectedAccountId =
      (prefAcc && state.accounts.some((a) => a.id === prefAcc) ? prefAcc : "") ||
      state.selectedAccountId ||
      state.accounts[0].id;
    await loadThreadsForAccount(state.selectedAccountId, prefThread);
  }
  if (state.groups.length > 0) {
    state.selectedGroupId =
      (prefGroup && state.groups.some((g) => g.id === prefGroup) ? prefGroup : "") ||
      state.selectedGroupId ||
      state.groups[0].id;
    await loadGroupMessages(state.selectedGroupId);
  }
  if (state.notes.length > 0 && !state.selectedNoteId) {
    selectNote(state.notes[0]);
  }
}

async function loadThreadsForAccount(accountId: string, prefThread?: string) {
  state.selectedAccountId = accountId;
  const res = await apiFetch<{ threads: ThreadView[] }>(`/api/v1/accounts/${accountId}/threads`);
  state.threads = res.threads || [];
  const nextTid =
    (prefThread && state.threads.some((t) => t.id === prefThread) ? prefThread : "") ||
    state.threads[0]?.id ||
    "";
  state.selectedThreadId = nextTid;
  if (nextTid) {
    const mRes = await apiFetch<{ messages: DirectMessageView[] }>(
      `/api/v1/threads/${nextTid}/messages`
    );
    state.directMessages = mRes.messages || [];
  } else {
    state.directMessages = [];
  }
}

async function loadGroupMessages(groupId: string) {
  state.selectedGroupId = groupId;
  const res = await apiFetch<{ messages: GroupMessageView[] }>(
    `/api/v1/groups/${groupId}/messages`
  );
  state.groupMessages = res.messages || [];
}

function syncNoteDraftFrom(n: CloudNoteView) {
  state.selectedNoteId = n.id;
  state.noteDraftTitle = n.title;
  state.noteDraftTags = n.tags.join(", ");
  state.noteDraftContent = n.content;
  state.noteDraftPinned = n.pinned;
}

function selectNote(n: CloudNoteView) {
  syncNoteDraftFrom(n);
  state.showRevisions = false;
  state.noteRevisions = [];
}

async function triggerWebHandoff(accountId: string, threadId?: string) {
  try {
    const res = await apiFetch<{ handoff: HandoffTicket }>(
      `/api/v1/accounts/${accountId}/web-handoff`,
      { method: "POST", body: threadId ? { threadId } : {} }
    );
    state.modal = { kind: "handoff", data: res.handoff };
    render();
  } catch (e: any) {
    showToast(`签发网页切换票据失败：${e.message}`, true);
  }
}

// ---------------- Rendering ----------------

function render() {
  const root = document.getElementById("app")!;
  if (!state.auth) {
    root.innerHTML = `<div class="auth-wrap"><div class="auth-card"><div class="brand" style="margin-bottom:12px"><span class="brand-dot"></span><span class="brand-title">叠号云端</span></div><div style="color:var(--muted)">正在连接云端核心…</div></div></div>`;
    return;
  }

  if (!state.auth.initialized || !state.auth.authenticated) {
    root.innerHTML = renderAuthScreen() + renderToast();
    bindAuthEvents();
    return;
  }

  const isMobile = document.documentElement.getAttribute("data-view") === "mobile";
  root.innerHTML = `
    <div class="wrap">
      <header class="app-header">
        <div class="brand">
          <span class="brand-dot"></span>
          <span class="brand-title">叠号云端</span>
          <span class="tag tag-muse">Muse Core v${escapeHtml(state.auth.version)}</span>
          <span class="brand-sub">首尔云端无头协议 · 同代理秒切网页端 · 东京免代理推送</span>
        </div>
        <div class="header-actions">
          <span class="ws-indicator" title="实时事件通道">
            <span class="ws-dot ${state.wsOnline ? "" : "offline"}"></span>
            ${state.wsOnline ? "实时在线" : "重连中"}
          </span>
          <button class="btn btn-sm" id="btnToggleView">${isMobile ? "电脑版" : "手机版"}</button>
          <button class="btn btn-sm" id="btnLogout">退出</button>
        </div>
      </header>
      <main>
        ${state.tab === "accounts" ? renderAccountsTab() : ""}
        ${state.tab === "chat" ? renderChatTab() : ""}
        ${state.tab === "groups" ? renderGroupsTab() : ""}
        ${state.tab === "notes" ? renderNotesTab() : ""}
        ${state.tab === "control" ? renderControlTab() : ""}
      </main>
    </div>
    ${renderDock()}
    ${renderModal()}
    ${renderToast()}
  `;

  bindGlobalEvents();
  if (state.tab === "accounts") bindAccountsEvents();
  if (state.tab === "chat") bindChatEvents();
  if (state.tab === "groups") bindGroupsEvents();
  if (state.tab === "notes") bindNotesEvents();
  if (state.tab === "control") bindControlEvents();
  if (state.modal) bindModalEvents();
}

function renderToast(): string {
  if (!state.toast) return "";
  return `<div class="toast ${state.toast.err ? "err" : ""}">${escapeHtml(state.toast.text)}</div>`;
}

function renderAuthScreen(): string {
  const isSetup = !state.auth!.initialized;
  return `
    <div class="auth-wrap">
      <div class="auth-card">
        <div class="brand" style="margin-bottom:6px">
          <span class="brand-dot"></span>
          <span class="brand-title">叠号云端 · Diehao Cloud</span>
        </div>
        <div style="font-size:12.5px;color:var(--muted);margin-bottom:16px">
          ${isSetup ? "首次初始化：创建唯一主人账号后将永久关闭公开注册。" : "单人强鉴权 · 首尔云端直连 · 无需 VPN / Tailscale"}
        </div>
        <form id="authForm" class="form-grid">
          <div class="field">
            <label>用户名</label>
            <input class="input" id="authUser" value="owner" autocomplete="username" required />
          </div>
          <div class="field">
            <label>密码（至少 8 位）</label>
            <input class="input" id="authPass" type="password" autocomplete="${isSetup ? "new-password" : "current-password"}" required />
          </div>
          ${
            isSetup && state.auth!.requiresSetupToken
              ? `<div class="field">
                  <label>初始化口令（Setup Token）</label>
                  <input class="input" id="authSetupTok" type="password" placeholder="查看首尔机 /etc/diehao/cloud.env" required />
                </div>`
              : ""
          }
          ${
            !isSetup && state.needTotp
              ? `<div class="field">
                  <label>动态验证码（2FA TOTP）</label>
                  <input class="input tabular" id="authTotp" inputmode="numeric" maxlength="6" placeholder="6 位动态码" required />
                </div>`
              : ""
          }
          <button class="btn btn-primary" type="submit" style="height:36px;margin-top:4px">
            ${isSetup ? "初始化并进入云端叠号" : "安全登录"}
          </button>
        </form>
      </div>
    </div>
  `;
}

function renderDock(): string {
  const items: Array<{ id: TabId; label: string; icon: string }> = [
    { id: "accounts", label: "账号", icon: "◈" },
    { id: "chat", label: "单聊", icon: "◌" },
    { id: "groups", label: "群聊", icon: "◎" },
    { id: "notes", label: "笔记", icon: "▤" },
    { id: "control", label: "控制", icon: "⌘" },
  ];
  return `
    <nav class="dock" aria-label="主导航">
      ${items
        .map(
          (it) => `
          <button class="dock-btn ${state.tab === it.id ? "active" : ""}" data-tab="${it.id}">
            <span style="font-size:15px;line-height:1">${it.icon}</span>
            <span>${it.label}</span>
          </button>`
        )
        .join("")}
    </nav>
  `;
}

function renderAccountsTab(): string {
  const total = state.accounts.length;
  const onlineCount = state.accounts.filter((a) => a.status !== "needs_auth" && a.hasCookie).length;
  const protoCount = state.accounts.filter((a) => a.mode === "protocol").length;
  const warnCount = state.accounts.filter((a) => a.sameIpWarning || a.status === "needs_auth").length;

  const filtered = state.accounts.filter((a) => {
    if (state.accountFilter === "protocol" && a.mode !== "protocol") return false;
    if (state.accountFilter === "web" && a.mode !== "web") return false;
    if (state.accountFilter === "warn" && !(a.sameIpWarning || a.status === "needs_auth")) return false;
    if (state.accountSearch.trim()) {
      const q = state.accountSearch.trim().toLowerCase();
      return (
        a.alias.toLowerCase().includes(q) ||
        (a.proxyName || "").toLowerCase().includes(q) ||
        (a.proxyExitIp || "").toLowerCase().includes(q)
      );
    }
    return true;
  });

  return `
    <section class="kpi-grid">
      <div class="kpi-card">
        <div class="kpi-label">Muse 云端账号</div>
        <div class="kpi-val tabular">${onlineCount} / ${total}</div>
        <div class="kpi-sub">静默保活每 30 分钟巡检</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">协议常驻 / 网页模式</div>
        <div class="kpi-val tabular">${protoCount} / ${total - protoCount}</div>
        <div class="kpi-sub">单号支持滑块秒切同 IP 网页端</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">共享记忆笔记</div>
        <div class="kpi-val tabular">${state.notes.length}</div>
        <div class="kpi-sub">SQLite FTS5 全文秒搜 + 历史回滚</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">远程 Chrome / 免代理推送</div>
        <div class="kpi-val tabular">${state.bridge?.clients.length || 0} · ${state.auth?.ntfyConfigured ? "就绪" : "未配"}</div>
        <div class="kpi-sub">${state.bridge?.connected ? "本地 Chrome 已接通" : "等待扩展 WSS 接入"}</div>
      </div>
    </section>

    <section class="toolbar-panel">
      <div class="toolbar-left">
        <input class="input" id="accSearch" placeholder="搜索账号别名 / 出口 IP…" value="${escapeHtml(state.accountSearch)}" style="width:200px" />
        <div class="seg seg-std" role="radiogroup" aria-label="账号筛选">
          <div class="seg-thumb" style="width:calc((100% - 4px)/4);transform:translateX(${["all", "protocol", "web", "warn"].indexOf(state.accountFilter) * 100}%)"></div>
          <button data-acc-filter="all" aria-checked="${state.accountFilter === "all"}">全部 ${total}</button>
          <button data-acc-filter="protocol" aria-checked="${state.accountFilter === "protocol"}">协议 ${protoCount}</button>
          <button data-acc-filter="web" aria-checked="${state.accountFilter === "web"}">网页 ${total - protoCount}</button>
          <button data-acc-filter="warn" aria-checked="${state.accountFilter === "warn"}">关注 ${warnCount}</button>
        </div>
      </div>
      <div class="toolbar-right">
        <button class="btn" id="btnManageProxies">代理池 (${state.proxies.length})</button>
        <button class="btn btn-primary" id="btnAddAccount">+ 添加 Muse 账号</button>
      </div>
    </section>

    ${
      filtered.length === 0
        ? `<div class="panel empty-state">还没有匹配的 Muse 账号。点击右上角「+ 添加 Muse 账号」，贴入 Cookie 并绑定独立代理即可 24×7 云端运行。</div>`
        : `<section class="acc-grid">${filtered.map(renderAccountCard).join("")}</section>`
    }
  `;
}

function renderAccountCard(acc: AccountView): string {
  const health = accountHealthInfo(acc);
  const expanded = state.expandedAccounts.has(acc.id);
  const usedPct = acc.quota?.planUsedPercent ?? null;
  const remainPct = usedPct !== null ? Math.max(0, 100 - usedPct) : null;
  const barCls =
    acc.status === "needs_auth"
      ? "muted"
      : remainPct === null
      ? ""
      : remainPct >= 50
      ? ""
      : remainPct >= 20
      ? "mid"
      : "low";
  const barWidth = remainPct !== null ? remainPct : acc.hasCookie ? 100 : 0;
  const quotaText =
    acc.quota?.planValue || (remainPct !== null ? `余 ${remainPct}%` : acc.hasCookie ? "满额" : "—");
  const modeIdx = acc.mode === "web" ? 1 : 0;

  return `
    <article class="acc-card ${acc.mode === "web" ? "mode-web" : ""}">
      <div class="acc-card-head">
        <div class="acc-title" title="${escapeHtml(acc.alias)}">${escapeHtml(acc.alias)}</div>
        <div class="seg seg-compact" role="radiogroup" aria-label="运行模式">
          <div class="seg-thumb" style="width:calc((100% - 4px)/2);transform:translateX(${modeIdx * 100}%)"></div>
          <button data-set-mode="${acc.id}:protocol" aria-checked="${acc.mode === "protocol"}">协议</button>
          <button data-set-mode="${acc.id}:web" aria-checked="${acc.mode === "web"}">网页</button>
        </div>
      </div>

      <div class="acc-card-status">
        <div class="acc-status-left">
          <span class="tag tag-muse">Muse</span>
          <span class="acc-mark ${health.cls}">● ${health.label}</span>
          ${acc.sameIpWarning ? `<span class="tag tag-warn" title="多个账号共用同一代理出口">同IP</span>` : ""}
        </div>
        <span class="acc-meta-right tabular">
          ${escapeHtml(acc.proxyName || "直连")} · ${fmtRelTime(acc.lastKeepaliveMs)}
        </span>
      </div>

      <div class="quota-row">
        <div class="quota-track"><div class="quota-fill ${barCls}" style="width:${barWidth}%"></div></div>
        <span class="quota-text tabular">${escapeHtml(quotaText)}</span>
      </div>

      <div class="acc-card-foot">
        <span class="acc-foot-left">${escapeHtml(acc.proxyExitIp || acc.quota?.planLabel || "独享隔离会话")}</span>
        <div class="acc-foot-actions">
          <button class="btn-link" data-open-chat="${acc.id}">对话</button>
          <button class="btn-link" data-handoff="${acc.id}">切网页</button>
          <button class="btn-link" data-edit-acc="${acc.id}">编辑</button>
          <button class="btn-link" data-toggle-detail="${acc.id}">${expanded ? "收起" : "详情"}</button>
        </div>
      </div>

      ${
        expanded
          ? `<div class="acc-details">
              <div class="kv-row"><span class="kv-k">Cookie 摘要</span><span class="kv-v">${escapeHtml(acc.cookiePreview || "未导入")} (v${acc.cookieVersion})</span></div>
              <div class="kv-row"><span class="kv-k">自动审批</span><span class="kv-v">${acc.autoApprove ? "开启（低危自动放行）" : "关闭（ntfy 推送人工审批）"}</span></div>
              ${acc.lastError ? `<div class="kv-row"><span class="kv-k">最近提示</span><span class="kv-v" style="color:var(--red)">${escapeHtml(acc.lastError)}</span></div>` : ""}
              <div style="display:flex;gap:6px;margin-top:4px">
                <button class="btn btn-sm" data-check-acc="${acc.id}">立即探活与查额</button>
                <button class="btn btn-sm btn-danger" data-del-acc="${acc.id}">删除账号</button>
              </div>
            </div>`
          : ""
      }
    </article>
  `;
}

function renderChatTab(): string {
  const activeAcc = state.accounts.find((a) => a.id === state.selectedAccountId);
  const activeThread = state.threads.find((t) => t.id === state.selectedThreadId);
  return `
    <div class="split-shell">
      <aside class="side-pane">
        <div style="font-size:12px;font-weight:650;color:var(--muted)">Muse 账号</div>
        <select class="select" id="chatAccSelect">
          ${state.accounts
            .map(
              (a) =>
                `<option value="${a.id}" ${a.id === state.selectedAccountId ? "selected" : ""}>${escapeHtml(a.alias)}</option>`
            )
            .join("")}
        </select>
        <div style="display:flex;align-items:center;justify-content:space-between;margin-top:6px">
          <span style="font-size:12px;font-weight:650;color:var(--muted)">独立会话（v0.10.0）</span>
          <button class="btn btn-sm" id="btnNewThread" ${!activeAcc ? "disabled" : ""}>+ 新会话</button>
        </div>
        ${
          state.threads.length === 0
            ? `<div style="font-size:12px;color:var(--muted);padding:12px 4px">请先添加 Muse 账号</div>`
            : state.threads
                .map(
                  (t) => `
                  <button class="list-item ${t.id === state.selectedThreadId ? "active" : ""}" data-select-thread="${t.id}">
                    <div class="list-item-top">
                      <span class="list-item-title">${t.isMain ? "★ " : ""}${escapeHtml(t.title)}</span>
                      <span class="tag tag-muted tabular">${t.messageCount}</span>
                    </div>
                    <div class="list-item-sub">${t.museSessionId ? `Session: ${escapeHtml(t.museSessionId.slice(0, 12))}` : "主协议通道"}</div>
                  </button>`
                )
                .join("")
        }
      </aside>

      <section class="main-pane">
        <div class="pane-head">
          <div>
            <div class="pane-title">${activeAcc ? `${escapeHtml(activeAcc.alias)} · ${escapeHtml(activeThread?.title || "主会话")}` : "未选择 Muse 账号"}</div>
            <div style="font-size:11.5px;color:var(--muted)">
              ${activeAcc ? `出口：${escapeHtml(activeAcc.proxyName || "直连")} · 支持协议与网页端同会话无缝接力` : "请先在账号页添加 Muse 账号"}
            </div>
          </div>
          <div style="display:flex;gap:6px">
            ${
              activeAcc
                ? `<button class="btn btn-sm" id="btnChatHandoff">在网页端接管此会话 ↗</button>`
                : ""
            }
          </div>
        </div>

        <div class="msg-scroll" id="directMsgList">
          ${
            state.directMessages.length === 0
              ? `<div class="empty-state">发送消息即可通过首尔云端 Rust 协议直连 Muse；支持流式思考、自动读写共享笔记，高危工具审批将通过东京 ntfy 秒推至手机。</div>`
              : state.directMessages
                  .map(
                    (m) => `
                    <div class="msg-card ${m.role}">
                      <div class="msg-head">
                        <span class="msg-sender">${m.role === "user" ? "我" : escapeHtml(activeAcc?.alias || "Muse")}</span>
                        <span class="tabular">${m.status === "streaming" ? "输出中…" : fmtRelTime(m.createdAtMs)}</span>
                      </div>
                      <div class="msg-body">
                        ${m.content ? renderMarkdown(m.content) : `<span style="color:var(--muted)">${escapeHtml(m.progress || "处理中…")}</span>`}
                      </div>
                      ${
                        m.noteActions && m.noteActions.length > 0
                          ? `<div style="display:flex;flex-wrap:wrap;gap:4px;margin-top:8px">
                              ${m.noteActions.map((na) => `<span class="tag tag-muse">▤ ${escapeHtml(na)}</span>`).join("")}
                            </div>`
                          : ""
                      }
                      ${
                        m.pendingApproval
                          ? `<div class="approval-box">
                              <div class="approval-title">⚠️ Muse 请求操作审批</div>
                              <div style="font-size:12.5px;color:var(--ink-2)">${escapeHtml(m.pendingApproval.summary)}</div>
                              <div class="approval-actions">
                                ${m.pendingApproval.options
                                  .map(
                                    (opt) =>
                                      `<button class="btn btn-sm ${opt.destructive ? "btn-danger" : "btn-primary"}" data-approve-msg="${m.id}" data-decision="${escapeHtml(opt.decision)}">${escapeHtml(opt.label)}</button>`
                                  )
                                  .join("")}
                              </div>
                            </div>`
                          : ""
                      }
                      ${m.error ? `<div style="margin-top:6px;font-size:12px;color:var(--red)">错误：${escapeHtml(m.error)}</div>` : ""}
                    </div>`
                  )
                  .join("")
          }
        </div>

        <div class="composer">
          <div class="composer-row">
            <textarea class="textarea" id="directInput" rows="2" placeholder="向 Muse 发送指令…（Ctrl+Enter 发送）" ${!activeThread ? "disabled" : ""}>${escapeHtml(state.directDraft)}</textarea>
            <button class="btn btn-primary" id="btnSendDirect" style="height:56px;padding:0 18px" ${!activeThread ? "disabled" : ""}>发送</button>
          </div>
          <div class="composer-foot">
            <label style="display:inline-flex;align-items:center;gap:6px;cursor:pointer">
              <input type="checkbox" id="chkIncludeNotes" ${state.directIncludeNotes ? "checked" : ""} />
              自动注入共享笔记索引（允许 Muse 读写云端笔记）
            </label>
            <span>协议通道 · 0 本地浏览器内存</span>
          </div>
        </div>
      </section>
    </div>
  `;
}

function renderGroupsTab(): string {
  const activeGroup = state.groups.find((g) => g.id === state.selectedGroupId);
  return `
    <div class="split-shell">
      <aside class="side-pane">
        <div style="display:flex;align-items:center;justify-content:space-between">
          <span style="font-size:12px;font-weight:650;color:var(--muted)">多助手协同群聊</span>
          <button class="btn btn-sm btn-primary" id="btnNewGroup">+ 新建群</button>
        </div>
        ${
          state.groups.length === 0
            ? `<div style="font-size:12px;color:var(--muted);padding:14px 4px">创建一个群聊，把多个 Muse 账号和你的 DSH / Antigravity / 管家拉在一起协作。</div>`
            : state.groups
                .map(
                  (g) => `
                  <button class="list-item ${g.id === state.selectedGroupId ? "active" : ""}" data-select-group="${g.id}">
                    <div class="list-item-top">
                      <span class="list-item-title">${escapeHtml(g.name)}</span>
                      <span class="tag ${g.mode === "roundtable" ? "tag-web" : "tag-muse"}">${g.mode === "roundtable" ? "圆桌" : "定向"}</span>
                    </div>
                    <div class="list-item-sub">${g.members.length} 位成员：${escapeHtml(g.members.map((m) => m.alias).join("、"))}</div>
                  </button>`
                )
                .join("")
        }
      </aside>

      <section class="main-pane">
        <div class="pane-head">
          <div>
            <div class="pane-title">${activeGroup ? escapeHtml(activeGroup.name) : "未选择群聊"}</div>
            <div style="font-size:11.5px;color:var(--muted)">
              ${activeGroup ? `成员：${escapeHtml(activeGroup.members.map((m) => m.alias).join(" · "))}` : "点击左侧新建多助手群聊"}
            </div>
          </div>
          ${
            activeGroup
              ? `<div style="display:flex;gap:6px;align-items:center">
                  <div class="seg seg-compact" role="radiogroup">
                    <div class="seg-thumb" style="width:calc((100% - 4px)/2);transform:translateX(${activeGroup.mode === "roundtable" ? 100 : 0}%)"></div>
                    <button data-group-mode="directed" aria-checked="${activeGroup.mode === "directed"}">定向</button>
                    <button data-group-mode="roundtable" aria-checked="${activeGroup.mode === "roundtable"}">圆桌</button>
                  </div>
                  <button class="btn btn-sm btn-danger" id="btnDelGroup">删群</button>
                </div>`
              : ""
          }
        </div>

        <div class="msg-scroll" id="groupMsgList">
          ${
            state.groupMessages.length === 0
              ? `<div class="empty-state">支持 @指定成员（定向模式）或全员并行讨论（圆桌模式），所有成员共享同一套云端笔记库。</div>`
              : state.groupMessages
                  .map(
                    (m) => `
                    <div class="msg-card ${m.role}">
                      <div class="msg-head">
                        <span class="msg-sender">${escapeHtml(m.senderName)} ${m.senderKind === "assistant" ? `<span class="tag tag-web">助手</span>` : m.senderKind === "muse" ? `<span class="tag tag-muse">Muse</span>` : ""}</span>
                        <span class="tabular">${m.status === "streaming" ? "输出中…" : fmtRelTime(m.createdAtMs)}</span>
                      </div>
                      <div class="msg-body">${m.content ? renderMarkdown(m.content) : `<span style="color:var(--muted)">${escapeHtml(m.progress || "思考中…")}</span>`}</div>
                      ${
                        m.noteActions && m.noteActions.length > 0
                          ? `<div style="display:flex;flex-wrap:wrap;gap:4px;margin-top:8px">
                              ${m.noteActions.map((na) => `<span class="tag tag-muse">▤ ${escapeHtml(na)}</span>`).join("")}
                            </div>`
                          : ""
                      }
                      ${m.error ? `<div style="margin-top:6px;font-size:12px;color:var(--red)">${escapeHtml(m.error)}</div>` : ""}
                    </div>`
                  )
                  .join("")
          }
        </div>

        <div class="composer">
          ${
            activeGroup
              ? `<div style="display:flex;flex-wrap:wrap;gap:4px">
                  ${activeGroup.members
                    .map(
                      (m) =>
                        `<button class="btn btn-sm" data-mention="${escapeHtml(m.alias)}">@${escapeHtml(m.alias)}</button>`
                    )
                    .join("")}
                </div>`
              : ""
          }
          <div class="composer-row">
            <textarea class="textarea" id="groupInput" rows="2" placeholder="在群聊中发言，可用 @成员 指定回复…" ${!activeGroup ? "disabled" : ""}>${escapeHtml(state.groupDraft)}</textarea>
            <button class="btn btn-primary" id="btnSendGroup" style="height:56px;padding:0 18px" ${!activeGroup ? "disabled" : ""}>发送</button>
          </div>
        </div>
      </section>
    </div>
  `;
}

function renderNotesTab(): string {
  const activeNote = state.notes.find((n) => n.id === state.selectedNoteId);
  return `
    <div class="split-shell">
      <aside class="side-pane">
        <div style="display:flex;gap:6px">
          <input class="input" id="noteSearchInput" placeholder="FTS5 全文秒搜…" value="${escapeHtml(state.noteSearch)}" style="flex:1;min-width:0" />
          <button class="btn btn-sm btn-primary" id="btnNewNote">+ 新笔记</button>
        </div>
        ${
          state.notes.length === 0
            ? `<div style="font-size:12px;color:var(--muted);padding:14px 4px">暂无笔记。你手动写或让 Muse / 助手通过 note_action 写入的笔记都会实时汇聚在这里。</div>`
            : state.notes
                .map(
                  (n) => `
                  <button class="list-item ${n.id === state.selectedNoteId ? "active" : ""}" data-select-note="${n.id}">
                    <div class="list-item-top">
                      <span class="list-item-title">${n.pinned ? "📌 " : ""}${escapeHtml(n.title)}</span>
                      <span class="tag tag-muted tabular">v${n.version}</span>
                    </div>
                    <div class="list-item-sub">${escapeHtml(n.sourceLabel || "我")} · ${fmtRelTime(n.updatedAtMs)}</div>
                  </button>`
                )
                .join("")
        }
      </aside>

      <section class="main-pane">
        <div class="pane-head">
          <div style="display:flex;align-items:center;gap:8px;flex:1;min-width:180px">
            <input class="input" id="noteTitleInput" placeholder="笔记标题" value="${escapeHtml(state.noteDraftTitle)}" style="font-weight:650;flex:1" />
            ${activeNote ? `<span class="tag tag-muse tabular">v${activeNote.version}</span>` : `<span class="tag tag-muted">新建</span>`}
          </div>
          <div style="display:flex;gap:6px;flex-wrap:wrap">
            <button class="btn btn-sm" id="btnTogglePin">${state.noteDraftPinned ? "取消置顶" : "置顶"}</button>
            ${activeNote ? `<button class="btn btn-sm" id="btnNoteRevs">历史版本</button>` : ""}
            <button class="btn btn-sm btn-primary" id="btnSaveNote">保存</button>
            ${activeNote ? `<button class="btn btn-sm btn-danger" id="btnDelNote">删除</button>` : ""}
          </div>
        </div>

        <div class="note-editor-wrap">
          <input class="input" id="noteTagsInput" placeholder="标签（逗号分隔，例如：架构, 巡检, 密钥句柄）" value="${escapeHtml(state.noteDraftTags)}" />
          ${
            state.showRevisions
              ? `<div class="panel" style="padding:10px 12px;background:var(--panel-2)">
                  <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px">
                    <strong style="font-size:12.5px">修订历史（支持一键回滚）</strong>
                    <button class="btn btn-sm" id="btnCloseRevs">关闭</button>
                  </div>
                  ${
                    state.noteRevisions.length === 0
                      ? `<div style="font-size:12px;color:var(--muted)">暂无历史快照</div>`
                      : state.noteRevisions
                          .map(
                            (r) => `
                            <div style="display:flex;justify-content:space-between;align-items:center;padding:6px 0;border-top:1px solid var(--line);font-size:12px">
                              <span><strong>v${r.version}</strong> · ${escapeHtml(r.editor)} · ${escapeHtml(r.summary)} (${fmtRelTime(r.createdAtMs)})</span>
                              <button class="btn btn-sm" data-rollback-ver="${r.version}">回滚到此版</button>
                            </div>`
                          )
                          .join("")
                  }
                </div>`
              : ""
          }
          <div class="note-split">
            <textarea class="textarea" id="noteContentInput" placeholder="支持 Markdown；多助手可通过章节增量更新协同维护…" style="min-height:360px;font-family:var(--font-mono);font-size:12.5px">${escapeHtml(state.noteDraftContent)}</textarea>
            <div class="note-preview msg-body" id="notePreviewBox">${renderMarkdown(state.noteDraftContent)}</div>
          </div>
        </div>
      </section>
    </div>
  `;
}

function renderControlTab(): string {
  const br = state.bridge;
  return `
    <div class="ctrl-grid">
      <section class="ctrl-card">
        <div class="ctrl-head">
          <span class="ctrl-title">自有助手（DSH / Antigravity / 管家）</span>
          <button class="btn btn-sm btn-primary" id="btnAddAssistant">+ 接入助手</button>
        </div>
        <div style="font-size:12px;color:var(--muted)">仅接入你自己可控的助手进入群聊和笔记协同，不提供对外第三方聚合 API 网关。</div>
        ${
          state.assistants.length === 0
            ? `<div style="font-size:12.5px;color:var(--muted);padding:10px 0">暂未配置自有助手。</div>`
            : state.assistants
                .map(
                  (a) => `
                  <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;padding:8px 10px;border:1px solid var(--border-card);border-radius:8px;background:var(--panel-2)">
                    <div style="min-width:0">
                      <div style="font-weight:600;font-size:13px">${escapeHtml(a.name)} <span class="tag tag-web">${escapeHtml(a.kind)}</span></div>
                      <div style="font-size:11.5px;color:var(--muted);overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${escapeHtml(a.endpointUrl)} · ${escapeHtml(a.model || "default")}</div>
                    </div>
                    <button class="btn btn-sm btn-danger" data-del-ast="${a.id}">移除</button>
                  </div>`
                )
                .join("")
        }
      </section>

      <section class="ctrl-card">
        <div class="ctrl-head">
          <span class="ctrl-title">远程 Chrome 浏览器桥接（WSS）</span>
          <span class="acc-mark ${br?.connected ? "" : "muted"}">● ${br?.connected ? `已连接 ${br.clients.length} 台` : "等待连接"}</span>
        </div>
        <div style="font-size:12px;color:var(--muted)">在你的桌面 Chrome 扩展中切到「云端模式」，填入下方 WSS 地址和令牌，即可让云端 Muse 按审批操控本机浏览器。</div>
        <div class="field">
          <label>云端 WebSocket 地址</label>
          <div class="code-line">${escapeHtml(br?.wsUrl || "wss://diehao.tsang98.studio/ws/browser-bridge")}</div>
        </div>
        <div class="field">
          <label>扩展鉴权令牌（Bridge Token）</label>
          <div class="code-line">${escapeHtml(br?.bridgeToken || "—")}</div>
        </div>
        <div style="display:flex;gap:8px;flex-wrap:wrap">
          <button class="btn btn-sm" id="btnCopyBridge">复制配置</button>
          <button class="btn btn-sm" id="btnRotateBridge">轮换令牌</button>
          <button class="btn btn-sm btn-primary" id="btnTestBridge" ${!br?.connected ? "disabled" : ""}>实测抓取当前标签页</button>
        </div>
      </section>

      <section class="ctrl-card">
        <div class="ctrl-head">
          <span class="ctrl-title">免代理实时推送（东京 ntfy 信令面）</span>
          <span class="acc-mark ${state.auth?.ntfyConfigured ? "" : "warn"}">● ${state.auth?.ntfyConfigured ? "已接通" : "未配置"}</span>
        </div>
        <div style="font-size:12px;color:var(--muted)">Muse 操作审批、长任务完成、账号登录态过期预警均由首尔核心直推东京 ntfy，安卓手机免代理秒收。</div>
        <div class="kv-row"><span class="kv-k">订阅 Topic</span><span class="kv-v">${escapeHtml(state.auth?.ntfyTopic || "未配置")}</span></div>
        <div style="display:flex;gap:8px">
          <button class="btn btn-sm btn-primary" id="btnTestPush" ${!state.auth?.ntfyConfigured ? "disabled" : ""}>发送一条测试推送到手机</button>
        </div>
      </section>

      <section class="ctrl-card">
        <div class="ctrl-head">
          <span class="ctrl-title">公网零信任安全（2FA 与设备管理）</span>
          <button class="btn btn-sm" id="btnSetupTotp">配置 2FA 动态码</button>
        </div>
        ${
          state.totpSetup
            ? `<div style="padding:10px;border:1px solid var(--border-card);border-radius:8px;background:var(--panel-2);display:grid;gap:6px">
                <div style="font-size:12px;font-weight:600">将下方密钥填入验证器 App（Google Authenticator / Bitwarden）后输入 6 位码激活：</div>
                <div class="code-line">${escapeHtml(state.totpSetup.secret)}</div>
                <div style="display:flex;gap:6px">
                  <input class="input tabular" id="totpVerifyInput" maxlength="6" placeholder="输入 6 位动态码" style="flex:1" />
                  <button class="btn btn-sm btn-primary" id="btnEnableTotp">激活 2FA</button>
                </div>
              </div>`
            : ""
        }
        <div style="font-size:12px;font-weight:600;color:var(--muted);margin-top:4px">已登录设备 (${state.devices.length})</div>
        ${state.devices
          .map(
            (d) => `
            <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;padding:6px 8px;border:1px solid var(--line);border-radius:6px;font-size:12px">
              <span>${escapeHtml(d.name)} ${d.current ? `<span class="tag tag-muse">当前</span>` : ""} · ${fmtRelTime(d.lastSeenMs)}</span>
              ${!d.current ? `<button class="btn btn-sm btn-danger" data-revoke-dev="${d.id}">下线</button>` : ""}
            </div>`
          )
          .join("")}
      </section>
    </div>
  `;
}

function renderModal(): string {
  if (!state.modal) return "";
  const { kind, data } = state.modal;
  if (kind === "account") {
    const acc: AccountView | undefined = data;
    return `
      <div class="modal-backdrop" id="modalBackdrop">
        <div class="modal-box">
          <div class="modal-title">${acc ? `编辑 Muse 账号 · ${escapeHtml(acc.alias)}` : "添加 Muse 账号"}</div>
          <form id="accForm" class="form-grid">
            <div class="field"><label>账号别名</label><input class="input" id="fAccAlias" value="${escapeHtml(acc?.alias || "")}" placeholder="如：Muse主号 / 研究一号" required /></div>
            <div class="field"><label>Muse Cookie${acc ? "（留空保持不变）" : ""}</label><textarea class="textarea" id="fAccCookie" rows="3" placeholder="粘贴 muse.ai Cookie 字符串（落盘 AES-256-GCM 加密）"></textarea></div>
            <div class="field">
              <label>绑定独立出口代理（强烈建议一账号一独立节点）</label>
              <select class="select" id="fAccProxy">
                <option value="">直连（不推荐多号共用）</option>
                ${state.proxies
                  .map(
                    (p) =>
                      `<option value="${p.id}" ${acc?.proxyId === p.id ? "selected" : ""}>${escapeHtml(p.name)} (${escapeHtml(p.hostHint)}${p.exitIp ? ` · ${p.exitIp}` : ""})</option>`
                  )
                  .join("")}
              </select>
            </div>
            <label style="display:flex;align-items:center;gap:6px;font-size:12.5px">
              <input type="checkbox" id="fAccAutoApprove" ${acc?.autoApprove ? "checked" : ""} />
              低危工具自动审批（关闭则高危/全部审批经 ntfy 推至手机确认）
            </label>
            <div class="modal-foot">
              <button class="btn" type="button" id="btnCloseModal">取消</button>
              <button class="btn btn-primary" type="submit">保存</button>
            </div>
          </form>
        </div>
      </div>
    `;
  }
  if (kind === "proxies") {
    return `
      <div class="modal-backdrop" id="modalBackdrop">
        <div class="modal-box" style="max-width:560px">
          <div class="modal-title">独立出口代理池（一账号一 IP 隔离）</div>
          <div style="display:grid;gap:8px;margin-bottom:14px">
            ${
              state.proxies.length === 0
                ? `<div style="font-size:12.5px;color:var(--muted)">暂无代理节点，可在下方添加 HTTP / SOCKS5 节点（含 sing-box / 住宅代理端口）。</div>`
                : state.proxies
                    .map(
                      (p) => `
                      <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;padding:8px 10px;border:1px solid var(--border-card);border-radius:8px;background:var(--panel-2)">
                        <div style="min-width:0">
                          <div style="font-weight:600;font-size:13px">${escapeHtml(p.name)} <span class="tag tag-muted">${escapeHtml(p.scheme)}</span></div>
                          <div style="font-size:11.5px;color:var(--muted)" class="tabular">${escapeHtml(p.hostHint)} · 出口: ${escapeHtml(p.exitIp || "未测")} · ${p.latencyMs ? `${p.latencyMs}ms` : "—"} · 已绑 ${p.boundAccountCount} 号</div>
                        </div>
                        <div style="display:flex;gap:4px">
                          <button class="btn btn-sm" data-test-proxy="${p.id}">测速</button>
                          <button class="btn btn-sm btn-danger" data-del-proxy="${p.id}">删</button>
                        </div>
                      </div>`
                    )
                    .join("")
            }
          </div>
          <form id="proxyForm" class="form-grid" style="border-top:1px solid var(--line);padding-top:12px">
            <div class="field"><label>节点名称</label><input class="input" id="fPrxName" placeholder="如：JP-家宽01 / SG-独享" required /></div>
            <div class="field"><label>代理地址（HTTP / SOCKS5）</label><input class="input" id="fPrxUrl" placeholder="socks5://user:pass@host:port 或 http://127.0.0.1:18082" required /></div>
            <div class="modal-foot">
              <button class="btn" type="button" id="btnCloseModal">关闭</button>
              <button class="btn btn-primary" type="submit">添加节点</button>
            </div>
          </form>
        </div>
      </div>
    `;
  }
  if (kind === "handoff") {
    const h: HandoffTicket = data;
    return `
      <div class="modal-backdrop" id="modalBackdrop">
        <div class="modal-box">
          <div class="modal-title">协议 → 网页端同 IP 无缝接力 · ${escapeHtml(h.accountAlias)}</div>
          <div style="font-size:12.5px;color:var(--ink-2);margin-bottom:10px">
            已签发<strong>一次性、30 秒有效</strong>的切换票据。本地叠号瘦客户端 / 安卓原生 App 凭此票据拉取同一份最新 Cookie 与同一条出口代理，直接秒开对应 Muse 网页端会话（含云端沙箱浏览器与连接器授权）。
          </div>
          <div class="form-grid">
            <div class="field"><label>目标 Muse 会话地址</label><div class="code-line">${escapeHtml(h.museUrl)}</div></div>
            <div class="field"><label>一次性切换票据（30s 失效）</label><div class="code-line">${escapeHtml(h.ticket)}</div></div>
          </div>
          <div class="modal-foot">
            <button class="btn" type="button" id="btnCopyTicket">复制票据</button>
            <a class="btn btn-primary" href="${escapeHtml(h.deepLink)}" style="text-decoration:none">唤起本机/安卓原生网页端 ↗</a>
            <button class="btn" type="button" id="btnCloseModal">关闭</button>
          </div>
        </div>
      </div>
    `;
  }
  if (kind === "assistant") {
    return `
      <div class="modal-backdrop" id="modalBackdrop">
        <div class="modal-box">
          <div class="modal-title">接入自有助手</div>
          <form id="astForm" class="form-grid">
            <div class="field"><label>助手名称</label><input class="input" id="fAstName" placeholder="如：熙熙(首尔DSH) / Antigravity / 管家" required /></div>
            <div class="field">
              <label>协议类型</label>
              <select class="select" id="fAstKind">
                <option value="openai_http">OpenAI 兼容 HTTP</option>
                <option value="dsh">DSH 节点</option>
                <option value="antigravity">Antigravity 桥接</option>
                <option value="webhook">自定义 Webhook</option>
              </select>
            </div>
            <div class="field"><label>接口地址</label><input class="input" id="fAstUrl" placeholder="http://127.0.0.1:xxxx/v1 或 https://..." required /></div>
            <div class="field"><label>模型名</label><input class="input" id="fAstModel" placeholder="如：gpt-4o / gemini-4-neon-high" /></div>
            <div class="field"><label>访问令牌（可选，AES-256-GCM 加密落盘）</label><input class="input" id="fAstKey" type="password" /></div>
            <div class="field"><label>系统人设提示词（可选）</label><textarea class="textarea" id="fAstSys" rows="2"></textarea></div>
            <div class="modal-foot">
              <button class="btn" type="button" id="btnCloseModal">取消</button>
              <button class="btn btn-primary" type="submit">保存接入</button>
            </div>
          </form>
        </div>
      </div>
    `;
  }
  if (kind === "group") {
    return `
      <div class="modal-backdrop" id="modalBackdrop">
        <div class="modal-box">
          <div class="modal-title">新建多助手协同群聊</div>
          <form id="grpForm" class="form-grid">
            <div class="field"><label>群聊名称</label><input class="input" id="fGrpName" placeholder="如：云端架构攻坚群" required /></div>
            <div class="field">
              <label>协同模式</label>
              <select class="select" id="fGrpMode">
                <option value="directed">定向模式（@谁谁回复）</option>
                <option value="roundtable">圆桌模式（未@时全员并行回复）</option>
              </select>
            </div>
            <div class="field">
              <label>选择群成员（Muse 账号 + 自有助手）</label>
              <div style="display:grid;gap:6px;max-height:180px;overflow-y:auto;padding:8px;border:1px solid var(--border-card);border-radius:6px;background:var(--panel-2)">
                ${state.accounts
                  .map(
                    (a) =>
                      `<label style="display:flex;align-items:center;gap:6px;font-size:12.5px"><input type="checkbox" name="grpMember" value="muse:${a.id}:${escapeHtml(a.alias)}" checked /> <span class="tag tag-muse">Muse</span> ${escapeHtml(a.alias)}</label>`
                  )
                  .join("")}
                ${state.assistants
                  .map(
                    (a) =>
                      `<label style="display:flex;align-items:center;gap:6px;font-size:12.5px"><input type="checkbox" name="grpMember" value="assistant:${a.id}:${escapeHtml(a.name)}" checked /> <span class="tag tag-web">助手</span> ${escapeHtml(a.name)}</label>`
                  )
                  .join("")}
              </div>
            </div>
            <div class="field"><label>群系统指令（可选）</label><textarea class="textarea" id="fGrpSys" rows="2" placeholder="如：分工协作，结论沉淀到共享笔记"></textarea></div>
            <div class="modal-foot">
              <button class="btn" type="button" id="btnCloseModal">取消</button>
              <button class="btn btn-primary" type="submit">创建群聊</button>
            </div>
          </form>
        </div>
      </div>
    `;
  }
  return "";
}

// ---------------- Event Bindings ----------------

function bindAuthEvents() {
  const form = document.getElementById("authForm") as HTMLFormElement | null;
  form?.addEventListener("submit", async (e) => {
    e.preventDefault();
    const username = (document.getElementById("authUser") as HTMLInputElement).value.trim();
    const password = (document.getElementById("authPass") as HTMLInputElement).value;
    const isSetup = !state.auth!.initialized;
    try {
      const endpoint = isSetup ? "/api/v1/auth/setup" : "/api/v1/auth/login";
      const body: any = {
        username,
        password,
        deviceName: `${navigator.platform || "Web"} · Browser`,
        platform: /Android|iPhone/i.test(navigator.userAgent) ? "mobile-web" : "desktop-web",
      };
      if (isSetup) {
        const stEl = document.getElementById("authSetupTok") as HTMLInputElement | null;
        if (stEl) body.setupToken = stEl.value.trim();
      } else if (state.needTotp) {
        const totpEl = document.getElementById("authTotp") as HTMLInputElement | null;
        if (totpEl) body.totpCode = totpEl.value.trim();
      }
      const res = await apiFetch<{ token: string }>(endpoint, { method: "POST", body });
      setToken(res.token);
      state.needTotp = false;
      state.auth = await apiFetch<AuthStatus>("/api/v1/auth/status");
      await loadAllData();
      startRealtime();
      showToast(isSetup ? "云端叠号初始化完成！" : "登录成功");
      render();
    } catch (err: any) {
      if (err.message === "NEED_TOTP") {
        state.needTotp = true;
        render();
        return;
      }
      showToast(err.message, true);
    }
  });
}

function bindGlobalEvents() {
  document.querySelectorAll<HTMLButtonElement>("[data-tab]").forEach((btn) => {
    btn.addEventListener("click", () => {
      state.tab = btn.dataset.tab as TabId;
      render();
    });
  });
  document.getElementById("btnToggleView")?.addEventListener("click", () => {
    const cur = document.documentElement.getAttribute("data-view");
    state.viewMode = cur === "mobile" ? "desktop" : "mobile";
    localStorage.setItem("diehao_view_mode", state.viewMode);
    applyViewportMode();
    render();
  });
  document.getElementById("btnLogout")?.addEventListener("click", async () => {
    try {
      await apiFetch("/api/v1/auth/logout", { method: "POST" });
    } catch {
      // ignore
    }
    stopWs?.();
    setToken("");
    state.auth = await apiFetch<AuthStatus>("/api/v1/auth/status");
    render();
  });
}

function bindAccountsEvents() {
  document.getElementById("accSearch")?.addEventListener("input", (e) => {
    state.accountSearch = (e.target as HTMLInputElement).value;
    render();
  });
  document.querySelectorAll<HTMLButtonElement>("[data-acc-filter]").forEach((b) => {
    b.addEventListener("click", () => {
      state.accountFilter = b.dataset.accFilter as any;
      localStorage.setItem("diehao_acc_filter", state.accountFilter);
      render();
    });
  });
  document.getElementById("btnAddAccount")?.addEventListener("click", () => {
    state.modal = { kind: "account" };
    render();
  });
  document.getElementById("btnManageProxies")?.addEventListener("click", () => {
    state.modal = { kind: "proxies" };
    render();
  });
  document.querySelectorAll<HTMLButtonElement>("[data-set-mode]").forEach((b) => {
    b.addEventListener("click", async () => {
      const [id, mode] = b.dataset.setMode!.split(":");
      try {
        await apiFetch(`/api/v1/accounts/${id}`, { method: "PUT", body: { mode } });
        await refreshAccounts();
        if (mode === "web") {
          await triggerWebHandoff(id);
        }
      } catch (e: any) {
        showToast(e.message, true);
      }
    });
  });
  document.querySelectorAll<HTMLButtonElement>("[data-handoff]").forEach((b) => {
    b.addEventListener("click", () => void triggerWebHandoff(b.dataset.handoff!));
  });
  document.querySelectorAll<HTMLButtonElement>("[data-open-chat]").forEach((b) => {
    b.addEventListener("click", async () => {
      await loadThreadsForAccount(b.dataset.openChat!);
      state.tab = "chat";
      render();
    });
  });
  document.querySelectorAll<HTMLButtonElement>("[data-edit-acc]").forEach((b) => {
    b.addEventListener("click", () => {
      const acc = state.accounts.find((x) => x.id === b.dataset.editAcc);
      state.modal = { kind: "account", data: acc };
      render();
    });
  });
  document.querySelectorAll<HTMLButtonElement>("[data-toggle-detail]").forEach((b) => {
    b.addEventListener("click", () => {
      const id = b.dataset.toggleDetail!;
      if (state.expandedAccounts.has(id)) state.expandedAccounts.delete(id);
      else state.expandedAccounts.add(id);
      render();
    });
  });
  document.querySelectorAll<HTMLButtonElement>("[data-check-acc]").forEach((b) => {
    b.addEventListener("click", async () => {
      showToast("正在通过云端协议探活并刷新额度…");
      try {
        await apiFetch(`/api/v1/accounts/${b.dataset.checkAcc}/check`, { method: "POST" });
        await refreshAccounts();
        showToast("探活完成");
      } catch (e: any) {
        showToast(e.message, true);
      }
    });
  });
  document.querySelectorAll<HTMLButtonElement>("[data-del-acc]").forEach((b) => {
    b.addEventListener("click", async () => {
      if (!confirm("确认删除此 Muse 账号及其本地对话记录？")) return;
      await apiFetch(`/api/v1/accounts/${b.dataset.delAcc}`, { method: "DELETE" });
      await refreshAccounts();
      showToast("已删除账号");
    });
  });
}

function bindChatEvents() {
  document.getElementById("chatAccSelect")?.addEventListener("change", async (e) => {
    await loadThreadsForAccount((e.target as HTMLSelectElement).value);
    render();
  });
  document.querySelectorAll<HTMLButtonElement>("[data-select-thread]").forEach((b) => {
    b.addEventListener("click", async () => {
      const tid = b.dataset.selectThread!;
      state.selectedThreadId = tid;
      const res = await apiFetch<{ messages: DirectMessageView[] }>(`/api/v1/threads/${tid}/messages`);
      state.directMessages = res.messages || [];
      render();
    });
  });
  document.getElementById("btnNewThread")?.addEventListener("click", async () => {
    const title = prompt("输入新独立会话标题：", "专题研究");
    if (!title) return;
    const res = await apiFetch<{ thread: ThreadView }>(
      `/api/v1/accounts/${state.selectedAccountId}/threads`,
      { method: "POST", body: { title } }
    );
    await loadThreadsForAccount(state.selectedAccountId, res.thread.id);
    render();
  });
  document.getElementById("btnChatHandoff")?.addEventListener("click", () => {
    void triggerWebHandoff(state.selectedAccountId, state.selectedThreadId || undefined);
  });
  document.getElementById("chkIncludeNotes")?.addEventListener("change", (e) => {
    state.directIncludeNotes = (e.target as HTMLInputElement).checked;
  });
  const input = document.getElementById("directInput") as HTMLTextAreaElement | null;
  input?.addEventListener("input", () => {
    state.directDraft = input.value;
  });
  const doSend = async () => {
    const content = state.directDraft.trim();
    if (!content || !state.selectedThreadId) return;
    state.directDraft = "";
    try {
      await apiFetch(`/api/v1/threads/${state.selectedThreadId}/messages`, {
        method: "POST",
        body: { content, includeNotes: state.directIncludeNotes },
      });
      const res = await apiFetch<{ messages: DirectMessageView[] }>(
        `/api/v1/threads/${state.selectedThreadId}/messages`
      );
      state.directMessages = res.messages || [];
      render();
    } catch (e: any) {
      showToast(e.message, true);
    }
  };
  document.getElementById("btnSendDirect")?.addEventListener("click", doSend);
  input?.addEventListener("keydown", (e) => {
    if ((e.ctrlKey || e.metaKey) && e.key === "Enter") {
      e.preventDefault();
      void doSend();
    }
  });
  document.querySelectorAll<HTMLButtonElement>("[data-approve-msg]").forEach((b) => {
    b.addEventListener("click", async () => {
      try {
        await apiFetch(`/api/v1/direct-messages/${b.dataset.approveMsg}/approve`, {
          method: "POST",
          body: { decision: b.dataset.decision },
        });
        showToast("已提交审批指令，Muse 继续执行中");
      } catch (e: any) {
        showToast(e.message, true);
      }
    });
  });
}

function bindGroupsEvents() {
  document.getElementById("btnNewGroup")?.addEventListener("click", () => {
    state.modal = { kind: "group" };
    render();
  });
  document.querySelectorAll<HTMLButtonElement>("[data-select-group]").forEach((b) => {
    b.addEventListener("click", async () => {
      await loadGroupMessages(b.dataset.selectGroup!);
      render();
    });
  });
  document.querySelectorAll<HTMLButtonElement>("[data-group-mode]").forEach((b) => {
    b.addEventListener("click", async () => {
      const g = state.groups.find((x) => x.id === state.selectedGroupId);
      if (!g) return;
      const mode = b.dataset.groupMode as "directed" | "roundtable";
      await apiFetch("/api/v1/groups", {
        method: "POST",
        body: { id: g.id, name: g.name, mode, members: g.members, systemPrompt: g.systemPrompt },
      });
      const res = await apiFetch<{ groups: GroupView[] }>("/api/v1/groups");
      state.groups = res.groups || [];
      render();
    });
  });
  document.getElementById("btnDelGroup")?.addEventListener("click", async () => {
    if (!confirm("确认删除此群聊？")) return;
    await apiFetch(`/api/v1/groups/${state.selectedGroupId}`, { method: "DELETE" });
    const res = await apiFetch<{ groups: GroupView[] }>("/api/v1/groups");
    state.groups = res.groups || [];
    state.selectedGroupId = state.groups[0]?.id || "";
    state.groupMessages = [];
    render();
  });
  document.querySelectorAll<HTMLButtonElement>("[data-mention]").forEach((b) => {
    b.addEventListener("click", () => {
      state.groupDraft = `${state.groupDraft.trim()} @${b.dataset.mention} `.trimStart();
      render();
    });
  });
  const input = document.getElementById("groupInput") as HTMLTextAreaElement | null;
  input?.addEventListener("input", () => {
    state.groupDraft = input.value;
  });
  const doSend = async () => {
    const content = state.groupDraft.trim();
    if (!content || !state.selectedGroupId) return;
    state.groupDraft = "";
    try {
      await apiFetch(`/api/v1/groups/${state.selectedGroupId}/messages`, {
        method: "POST",
        body: { content },
      });
      await loadGroupMessages(state.selectedGroupId);
      render();
    } catch (e: any) {
      showToast(e.message, true);
    }
  };
  document.getElementById("btnSendGroup")?.addEventListener("click", doSend);
  input?.addEventListener("keydown", (e) => {
    if ((e.ctrlKey || e.metaKey) && e.key === "Enter") {
      e.preventDefault();
      void doSend();
    }
  });
}

function bindNotesEvents() {
  document.getElementById("noteSearchInput")?.addEventListener("input", async (e) => {
    state.noteSearch = (e.target as HTMLInputElement).value;
    const res = await apiFetch<{ notes: CloudNoteView[] }>(
      `/api/v1/notes?q=${encodeURIComponent(state.noteSearch)}`
    );
    state.notes = res.notes || [];
    render();
  });
  document.getElementById("btnNewNote")?.addEventListener("click", () => {
    state.selectedNoteId = "";
    state.noteDraftTitle = "";
    state.noteDraftTags = "";
    state.noteDraftContent = "";
    state.noteDraftPinned = false;
    state.showRevisions = false;
    render();
  });
  document.querySelectorAll<HTMLButtonElement>("[data-select-note]").forEach((b) => {
    b.addEventListener("click", () => {
      const n = state.notes.find((x) => x.id === b.dataset.selectNote);
      if (n) selectNote(n);
      render();
    });
  });
  document.getElementById("noteTitleInput")?.addEventListener("input", (e) => {
    state.noteDraftTitle = (e.target as HTMLInputElement).value;
  });
  document.getElementById("noteTagsInput")?.addEventListener("input", (e) => {
    state.noteDraftTags = (e.target as HTMLInputElement).value;
  });
  document.getElementById("noteContentInput")?.addEventListener("input", (e) => {
    state.noteDraftContent = (e.target as HTMLTextAreaElement).value;
    const prev = document.getElementById("notePreviewBox");
    if (prev) prev.innerHTML = renderMarkdown(state.noteDraftContent);
  });
  document.getElementById("btnTogglePin")?.addEventListener("click", () => {
    state.noteDraftPinned = !state.noteDraftPinned;
    render();
  });
  document.getElementById("btnSaveNote")?.addEventListener("click", async () => {
    const active = state.notes.find((x) => x.id === state.selectedNoteId);
    const tags = state.noteDraftTags
      .split(/[,，]/)
      .map((s) => s.trim())
      .filter(Boolean);
    try {
      const res = await apiFetch<{ note: CloudNoteView }>("/api/v1/notes", {
        method: "POST",
        body: {
          id: state.selectedNoteId || undefined,
          title: state.noteDraftTitle.trim() || "未命名笔记",
          content: state.noteDraftContent,
          tags,
          pinned: state.noteDraftPinned,
          expectedVersion: active?.version,
        },
      });
      const nRes = await apiFetch<{ notes: CloudNoteView[] }>("/api/v1/notes");
      state.notes = nRes.notes || [];
      selectNote(res.note);
      showToast(`已保存（v${res.note.version}）`);
      render();
    } catch (e: any) {
      showToast(e.message, true);
    }
  });
  document.getElementById("btnNoteRevs")?.addEventListener("click", async () => {
    if (!state.selectedNoteId) return;
    const res = await apiFetch<{ revisions: NoteRevisionView[] }>(
      `/api/v1/notes/${state.selectedNoteId}/revisions`
    );
    state.noteRevisions = res.revisions || [];
    state.showRevisions = true;
    render();
  });
  document.getElementById("btnCloseRevs")?.addEventListener("click", () => {
    state.showRevisions = false;
    render();
  });
  document.querySelectorAll<HTMLButtonElement>("[data-rollback-ver]").forEach((b) => {
    b.addEventListener("click", async () => {
      const ver = Number(b.dataset.rollbackVer);
      const res = await apiFetch<{ note: CloudNoteView }>(
        `/api/v1/notes/${state.selectedNoteId}/rollback`,
        { method: "POST", body: { version: ver } }
      );
      selectNote(res.note);
      const nRes = await apiFetch<{ notes: CloudNoteView[] }>("/api/v1/notes");
      state.notes = nRes.notes || [];
      showToast(`已回滚至 v${ver}（新版本 v${res.note.version}）`);
      render();
    });
  });
  document.getElementById("btnDelNote")?.addEventListener("click", async () => {
    if (!state.selectedNoteId || !confirm("确认删除这篇笔记？")) return;
    await apiFetch(`/api/v1/notes/${state.selectedNoteId}`, { method: "DELETE" });
    state.notes = state.notes.filter((n) => n.id !== state.selectedNoteId);
    state.selectedNoteId = "";
    state.noteDraftTitle = "";
    state.noteDraftContent = "";
    showToast("已删除笔记");
    render();
  });
}

function bindControlEvents() {
  document.getElementById("btnAddAssistant")?.addEventListener("click", () => {
    state.modal = { kind: "assistant" };
    render();
  });
  document.querySelectorAll<HTMLButtonElement>("[data-del-ast]").forEach((b) => {
    b.addEventListener("click", async () => {
      await apiFetch(`/api/v1/assistants/${b.dataset.delAst}`, { method: "DELETE" });
      await refreshControl();
      showToast("已移除助手");
    });
  });
  document.getElementById("btnCopyBridge")?.addEventListener("click", async () => {
    if (!state.bridge) return;
    await navigator.clipboard.writeText(
      `WS: ${state.bridge.wsUrl}\nToken: ${state.bridge.bridgeToken}`
    );
    showToast("已复制远程 Chrome 桥接配置");
  });
  document.getElementById("btnRotateBridge")?.addEventListener("click", async () => {
    await apiFetch("/api/v1/browser-bridge/rotate-token", { method: "POST" });
    await refreshControl();
    showToast("已轮换桥接令牌，请更新 Chrome 扩展");
  });
  document.getElementById("btnTestBridge")?.addEventListener("click", async () => {
    try {
      const res = await apiFetch<any>("/api/v1/browser-bridge/command", {
        method: "POST",
        body: { method: "get_page_snapshot", params: {} },
      });
      showToast(`已成功抓取本机 Chrome：${res.result?.title || "OK"}`);
    } catch (e: any) {
      showToast(e.message, true);
    }
  });
  document.getElementById("btnTestPush")?.addEventListener("click", async () => {
    try {
      await apiFetch("/api/v1/push/test", { method: "POST" });
      showToast("已发送测试推送至东京 ntfy，请查看手机！");
    } catch (e: any) {
      showToast(e.message, true);
    }
  });
  document.getElementById("btnSetupTotp")?.addEventListener("click", async () => {
    const res = await apiFetch<{ secret: string; otpauthUrl: string }>("/api/v1/auth/totp/setup", {
      method: "POST",
    });
    state.totpSetup = res;
    render();
  });
  document.getElementById("btnEnableTotp")?.addEventListener("click", async () => {
    const code = (document.getElementById("totpVerifyInput") as HTMLInputElement).value.trim();
    try {
      await apiFetch("/api/v1/auth/totp/enable", { method: "POST", body: { code } });
      state.totpSetup = null;
      showToast("2FA 动态验证码已激活！");
      render();
    } catch (e: any) {
      showToast(e.message, true);
    }
  });
  document.querySelectorAll<HTMLButtonElement>("[data-revoke-dev]").forEach((b) => {
    b.addEventListener("click", async () => {
      await apiFetch(`/api/v1/auth/devices/${b.dataset.revokeDev}`, { method: "DELETE" });
      await refreshControl();
      showToast("已强制下线该设备");
    });
  });
}

function bindModalEvents() {
  const close = () => {
    state.modal = null;
    render();
  };
  document.getElementById("btnCloseModal")?.addEventListener("click", close);
  document.getElementById("modalBackdrop")?.addEventListener("click", (e) => {
    if (e.target === e.currentTarget) close();
  });

  document.getElementById("accForm")?.addEventListener("submit", async (e) => {
    e.preventDefault();
    const acc: AccountView | undefined = state.modal?.data;
    const alias = (document.getElementById("fAccAlias") as HTMLInputElement).value.trim();
    const cookie = (document.getElementById("fAccCookie") as HTMLTextAreaElement).value.trim();
    const proxyId = (document.getElementById("fAccProxy") as HTMLSelectElement).value || null;
    const autoApprove = (document.getElementById("fAccAutoApprove") as HTMLInputElement).checked;
    try {
      if (acc) {
        const body: any = { alias, proxyId, autoApprove };
        if (cookie) body.cookie = cookie;
        await apiFetch(`/api/v1/accounts/${acc.id}`, { method: "PUT", body });
      } else {
        await apiFetch("/api/v1/accounts", {
          method: "POST",
          body: { alias, cookie, proxyId, autoApprove },
        });
      }
      state.modal = null;
      await refreshAccounts();
      showToast("Muse 账号已加密保存");
    } catch (err: any) {
      showToast(err.message, true);
    }
  });

  document.getElementById("proxyForm")?.addEventListener("submit", async (e) => {
    e.preventDefault();
    const name = (document.getElementById("fPrxName") as HTMLInputElement).value.trim();
    const proxyUrl = (document.getElementById("fPrxUrl") as HTMLInputElement).value.trim();
    try {
      await apiFetch("/api/v1/proxies", { method: "POST", body: { name, proxyUrl } });
      await refreshAccounts();
      showToast("已添加代理节点");
    } catch (err: any) {
      showToast(err.message, true);
    }
  });
  document.querySelectorAll<HTMLButtonElement>("[data-test-proxy]").forEach((b) => {
    b.addEventListener("click", async () => {
      showToast("正在探测出口 IP 与延迟…");
      try {
        const res = await apiFetch<any>(`/api/v1/proxies/${b.dataset.testProxy}/test`, {
          method: "POST",
        });
        await refreshAccounts();
        showToast(`可用 · ${res.latencyMs}ms · 出口 ${res.exitIp || "OK"}`);
      } catch (err: any) {
        showToast(err.message, true);
      }
    });
  });
  document.querySelectorAll<HTMLButtonElement>("[data-del-proxy]").forEach((b) => {
    b.addEventListener("click", async () => {
      await apiFetch(`/api/v1/proxies/${b.dataset.delProxy}`, { method: "DELETE" });
      await refreshAccounts();
    });
  });

  document.getElementById("btnCopyTicket")?.addEventListener("click", async () => {
    const h: HandoffTicket = state.modal?.data;
    await navigator.clipboard.writeText(h.ticket);
    showToast("已复制一次性票据（30s 内有效）");
  });

  document.getElementById("astForm")?.addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      await apiFetch("/api/v1/assistants", {
        method: "POST",
        body: {
          name: (document.getElementById("fAstName") as HTMLInputElement).value.trim(),
          kind: (document.getElementById("fAstKind") as HTMLSelectElement).value,
          endpointUrl: (document.getElementById("fAstUrl") as HTMLInputElement).value.trim(),
          model: (document.getElementById("fAstModel") as HTMLInputElement).value.trim(),
          apiKey: (document.getElementById("fAstKey") as HTMLInputElement).value.trim() || undefined,
          systemPrompt: (document.getElementById("fAstSys") as HTMLTextAreaElement).value,
        },
      });
      state.modal = null;
      await refreshControl();
      showToast("自有助手已接入");
    } catch (err: any) {
      showToast(err.message, true);
    }
  });

  document.getElementById("grpForm")?.addEventListener("submit", async (e) => {
    e.preventDefault();
    const members: GroupMemberRef[] = [];
    document
      .querySelectorAll<HTMLInputElement>('input[name="grpMember"]:checked')
      .forEach((chk) => {
        const [kind, id, ...rest] = chk.value.split(":");
        members.push({ kind: kind as any, id, alias: rest.join(":") });
      });
    try {
      const res = await apiFetch<{ group: GroupView }>("/api/v1/groups", {
        method: "POST",
        body: {
          name: (document.getElementById("fGrpName") as HTMLInputElement).value.trim(),
          mode: (document.getElementById("fGrpMode") as HTMLSelectElement).value,
          members,
          systemPrompt: (document.getElementById("fGrpSys") as HTMLTextAreaElement).value,
        },
      });
      state.modal = null;
      const gRes = await apiFetch<{ groups: GroupView[] }>("/api/v1/groups");
      state.groups = gRes.groups || [];
      await loadGroupMessages(res.group.id);
      showToast("多助手群聊已创建");
      render();
    } catch (err: any) {
      showToast(err.message, true);
    }
  });
}

void bootstrap();
