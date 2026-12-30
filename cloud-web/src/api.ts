export interface AuthStatus {
  initialized: boolean;
  authenticated: boolean;
  requiresSetupToken: boolean;
  ntfyConfigured: boolean;
  ntfyTopic?: string | null;
  publicUrl: string;
  version: string;
}

export interface ProxyView {
  id: string;
  name: string;
  proxyPreview: string;
  scheme: string;
  hostHint: string;
  region: string;
  exitIp?: string | null;
  latencyMs?: number | null;
  status: string;
  boundAccountCount: number;
  updatedAtMs: number;
}

export interface QuotaDetail {
  planLabel: string;
  planValue: string;
  planSubtext?: string | null;
  planUsedPercent?: number | null;
  extraLabel?: string | null;
  extraValue?: string | null;
}

export interface AccountView {
  id: string;
  alias: string;
  provider: string;
  displayName?: string | null;
  status: string;
  mode: "protocol" | "web";
  hasCookie: boolean;
  cookiePreview: string;
  cookieVersion: number;
  proxyId?: string | null;
  proxyName?: string | null;
  proxyExitIp?: string | null;
  sameIpWarning: boolean;
  quota?: QuotaDetail | null;
  activeThreadId?: string | null;
  autoApprove: boolean;
  lastKeepaliveMs?: number | null;
  lastError?: string | null;
  updatedAtMs: number;
}

export interface ThreadView {
  id: string;
  accountId: string;
  title: string;
  museSessionId?: string | null;
  museUrl: string;
  isMain: boolean;
  messageCount: number;
  updatedAtMs: number;
}

export interface ApprovalOption {
  label: string;
  decision: string;
  destructive?: boolean;
}

export interface ApprovalRequest {
  provider: string;
  approvalId: string;
  summary: string;
  options: ApprovalOption[];
}

export interface DirectMessageView {
  id: string;
  threadId: string;
  accountId: string;
  role: "user" | "assistant";
  content: string;
  status: string;
  progress?: string | null;
  pendingApproval?: ApprovalRequest | null;
  noteActions?: string[];
  error?: string | null;
  createdAtMs: number;
}

export interface AssistantView {
  id: string;
  name: string;
  kind: string;
  endpointUrl: string;
  model: string;
  systemPrompt: string;
  hasApiKey: boolean;
  apiKeyPreview: string;
  enabled: boolean;
  updatedAtMs: number;
}

export interface GroupMemberRef {
  kind: "muse" | "assistant";
  id: string;
  alias: string;
}

export interface GroupView {
  id: string;
  name: string;
  mode: "directed" | "roundtable";
  members: GroupMemberRef[];
  systemPrompt: string;
  updatedAtMs: number;
}

export interface GroupMessageView {
  id: string;
  groupId: string;
  role: "user" | "assistant";
  senderKind: string;
  senderId: string;
  senderName: string;
  content: string;
  status: string;
  progress?: string | null;
  targets?: string[];
  pendingApproval?: ApprovalRequest | null;
  noteActions?: string[];
  error?: string | null;
  createdAtMs: number;
}

export interface CloudNoteView {
  id: string;
  title: string;
  content: string;
  tags: string[];
  pinned: boolean;
  sourceLabel?: string | null;
  version: number;
  createdAtMs: number;
  updatedAtMs: number;
}

export interface NoteRevisionView {
  id: string;
  noteId: string;
  version: number;
  title: string;
  content: string;
  editor: string;
  summary: string;
  createdAtMs: number;
}

export interface DeviceInfo {
  id: string;
  name: string;
  platform: string;
  createdAtMs: number;
  lastSeenMs: number;
  current: boolean;
}

export interface BrowserBridgeStatus {
  connected: boolean;
  clients: Array<{
    clientId: string;
    label: string;
    extensionVersion: string;
    connectedAtMs: number;
    lastPingMs: number;
  }>;
  bridgeToken: string;
  wsUrl: string;
}

export interface HandoffTicket {
  ticket: string;
  expiresAtMs: number;
  accountId: string;
  accountAlias: string;
  museUrl: string;
  deepLink: string;
}

const TOKEN_KEY = "diehao_cloud_token_v1";

export function getToken(): string {
  return localStorage.getItem(TOKEN_KEY) || "";
}

export function setToken(token: string): void {
  if (token) localStorage.setItem(TOKEN_KEY, token);
  else localStorage.removeItem(TOKEN_KEY);
}

export async function apiFetch<T = any>(
  path: string,
  opts: { method?: string; body?: any } = {}
): Promise<T> {
  const headers: Record<string, string> = {};
  const tok = getToken();
  if (tok) headers["Authorization"] = `Bearer ${tok}`;
  if (opts.body !== undefined) headers["Content-Type"] = "application/json";

  const res = await fetch(path, {
    method: opts.method || "GET",
    headers,
    body: opts.body !== undefined ? JSON.stringify(opts.body) : undefined,
  });
  const text = await res.text();
  let data: any = {};
  try {
    data = text ? JSON.parse(text) : {};
  } catch {
    data = { error: text || `HTTP ${res.status}` };
  }
  if (!res.ok) {
    throw new Error(data?.error || `HTTP ${res.status}`);
  }
  return data as T;
}

export function connectEventSocket(
  onEvent: (ev: { type: string; data: any }) => void,
  onStatus: (online: boolean) => void
): () => void {
  let ws: WebSocket | null = null;
  let closed = false;
  let timer: number | null = null;

  const open = () => {
    if (closed) return;
    const tok = getToken();
    if (!tok) {
      onStatus(false);
      return;
    }
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    ws = new WebSocket(`${proto}//${location.host}/api/v1/ws?token=${encodeURIComponent(tok)}`);
    ws.onopen = () => onStatus(true);
    ws.onmessage = (e) => {
      try {
        const msg = JSON.parse(String(e.data));
        onEvent(msg);
      } catch {
        // ignore
      }
    };
    ws.onclose = () => {
      onStatus(false);
      if (!closed) {
        timer = window.setTimeout(open, 3000);
      }
    };
    ws.onerror = () => {
      ws?.close();
    };
  };

  open();
  return () => {
    closed = true;
    if (timer !== null) clearTimeout(timer);
    ws?.close();
  };
}
