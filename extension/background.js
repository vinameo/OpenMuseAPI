/**
 * Muse Kit — Chrome MV3 Service Worker (background.js).
 *
 * Connects to Python server (`ws://127.0.0.1:9773`), syncs cookies (including HttpOnly
 * `hatch_sess`), /api/session info, localStorage, and sessionStorage, routes commands &
 * streaming turns to a signed-in `muse.ai` tab, and posts authenticated callbacks to
 * `http://127.0.0.1:8773/api/ext/callback`.
 */

const AGENT_HTTP_BASE = 'http://127.0.0.1:8773';
const AGENT_WS_URL = 'ws://127.0.0.1:9773';
const MUSE_URLS = ['https://muse.ai/*', 'https://*.muse.ai/*'];
const MUSE_APP_URL = 'https://muse.ai/';

function arrayBufferToBase64(buffer) {
  const bytes = new Uint8Array(buffer);
  const chunkSize = 0x8000;
  let binary = '';
  for (let i = 0; i < bytes.length; i += chunkSize) {
    binary += String.fromCharCode(...bytes.subarray(i, i + chunkSize));
  }
  return btoa(binary);
}

const CAPTURE_URLS = [
  'https://muse.ai/*',
  'https://*.muse.ai/*',
  'https://*.metaaivm.com/*',
];
const SENSITIVE_HEADER_NAMES = new Set(['cookie', 'authorization', 'x-csrf-token']);

let ws = null;
let profileId = null;
let callbackSecret = null;
let captureMode = false;
let manualDisconnect = false;
let state = 'off'; // off | idle | running
let initPromise = null;
let connectInFlight = null;
let heartbeatTimer = null;
let cookieSyncTimer = null;
let lastCookieSummary = { count: 0, hasSessionCookie: false, names: [] };

const metrics = {
  requestCount: 0,
  successCount: 0,
  failedCount: 0,
  captureCount: 0,
  lastError: null,
};

const requestLog = [];
const pendingCaptures = new Map();

// ─── Logging & Status ────────────────────────────────────────

function addLog(entry) {
  requestLog.unshift(entry);
  if (requestLog.length > 100) requestLog.pop();
  chrome.runtime.sendMessage({ type: 'REQUEST_LOG_UPDATE', log: requestLog }).catch(() => {});
}

function updateLog(id, updates) {
  const row = requestLog.find((r) => r.id === id);
  if (row) Object.assign(row, updates);
  chrome.runtime.sendMessage({ type: 'REQUEST_LOG_UPDATE', log: requestLog }).catch(() => {});
}

function setState(next) {
  state = next;
  const badges = { idle: '●', running: '▶', off: '○' };
  const colors = { idle: '#22c55e', running: '#f59e0b', off: '#6b7280' };
  chrome.action.setBadgeText({ text: badges[state] || '' }).catch(() => {});
  chrome.action.setBadgeBackgroundColor({ color: colors[state] || '#000' }).catch(() => {});
  chrome.runtime.sendMessage({ type: 'STATUS_PUSH' }).catch(() => {});
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

// ─── Cookie & Session Sync ───────────────────────────────────

async function readMuseCookies() {
  if (!chrome.cookies?.getAll) return [];
  try {
    const list = await chrome.cookies.getAll({ domain: 'muse.ai' });
    const mapped = (list || []).map((c) => ({
      name: c.name,
      value: c.value,
      domain: c.domain,
      path: c.path,
      secure: Boolean(c.secure),
      httpOnly: Boolean(c.httpOnly),
      expirationDate: c.expirationDate || null,
    }));
    const names = mapped.map((c) => c.name).sort();
    lastCookieSummary = {
      count: mapped.length,
      hasSessionCookie: mapped.some((c) => c.name === 'hatch_sess' || c.name.includes('sess')),
      names,
    };
    return mapped;
  } catch {
    return [];
  }
}

if (chrome.cookies?.onChanged) {
  chrome.cookies.onChanged.addListener((changeInfo) => {
    const domain = changeInfo?.cookie?.domain || '';
    if (!domain.includes('muse.ai')) return;
    if (cookieSyncTimer !== null) clearTimeout(cookieSyncTimer);
    cookieSyncTimer = setTimeout(() => {
      cookieSyncTimer = null;
      void pushTabStatus({ syncSession: true });
    }, 600);
  });
}

// ─── Initialization & Alarms ─────────────────────────────────

async function reinjectOpenMuseTabs() {
  try {
    const tabs = await chrome.tabs.query({ url: MUSE_URLS });
    for (const t of tabs) {
      if (!t.discarded) {
        await ensureScriptsInjected(t.id).catch(() => {});
      }
    }
  } catch {}
}

chrome.runtime.onInstalled.addListener(() => {
  void ensureInitialized();
  void reinjectOpenMuseTabs();
});
chrome.runtime.onStartup.addListener(() => void ensureInitialized());

chrome.alarms.onAlarm.addListener(async (alarm) => {
  await ensureInitialized();
  if (alarm.name === 'reconnect') connectToAgent();
  if (alarm.name === 'keepAlive') keepAlive();
});

function ensureInitialized() {
  if (!initPromise) {
    initPromise = initialize().catch((err) => {
      initPromise = null;
      console.error('[MuseKit] Init failed:', err);
      throw err;
    });
  }
  return initPromise;
}

async function initialize() {
  const data = await chrome.storage.local.get([
    'profileId',
    'callbackSecret',
    'captureMode',
    'metrics',
  ]);
  if (data.profileId) {
    profileId = data.profileId;
  } else {
    profileId = crypto.randomUUID();
    await chrome.storage.local.set({ profileId });
  }
  if (data.callbackSecret) callbackSecret = data.callbackSecret;
  if (typeof data.captureMode === 'boolean') captureMode = data.captureMode;
  if (data.metrics) Object.assign(metrics, data.metrics);

  await reinjectOpenMuseTabs();
  connectToAgent();
  chrome.alarms.create('keepAlive', { periodInMinutes: 0.4 });
}

void ensureInitialized();

// ─── Capture Mode (webRequest -> /api/ext/netlog) ───────────

chrome.webRequest.onBeforeRequest.addListener(
  (details) => {
    if (!captureMode) return;
    if (details.method !== 'POST' && details.method !== 'PUT') return;
    if (details.url.includes('127.0.0.1:8773') || details.url.includes('/api/falco')) return;
    let body = null;
    if (details.requestBody?.raw?.length) {
      try {
        const total = details.requestBody.raw.reduce((acc, part) => acc + (part.bytes?.byteLength || 0), 0);
        const merged = new Uint8Array(total);
        let offset = 0;
        for (const part of details.requestBody.raw) {
          if (!part.bytes) continue;
          merged.set(new Uint8Array(part.bytes), offset);
          offset += part.bytes.byteLength;
        }
        body = new TextDecoder('utf-8').decode(merged);
      } catch {
        body = null;
      }
    } else if (details.requestBody?.formData) {
      const sp = new URLSearchParams();
      for (const [k, vals] of Object.entries(details.requestBody.formData)) {
        for (const v of vals) sp.append(k, String(v));
      }
      body = sp.toString();
    }
    pendingCaptures.set(details.requestId, {
      ts: new Date().toISOString(),
      source: `webRequest:${details.type || 'other'}`,
      url: details.url,
      method: details.method,
      body,
      headers: {},
    });
  },
  { urls: CAPTURE_URLS },
  ['requestBody'],
);

chrome.webRequest.onBeforeSendHeaders.addListener(
  (details) => {
    if (!captureMode) return;
    const rec = pendingCaptures.get(details.requestId);
    if (!rec || !details.requestHeaders) return;
    const safe = {};
    for (const h of details.requestHeaders) {
      const name = String(h.name || '');
      if (!name || SENSITIVE_HEADER_NAMES.has(name.toLowerCase())) continue;
      if (name.toLowerCase() === 'content-type' || name.toLowerCase().startsWith('x-')) {
        safe[name] = h.value || '';
      }
    }
    rec.headers = safe;
  },
  { urls: CAPTURE_URLS },
  ['requestHeaders', 'extraHeaders'],
);

chrome.webRequest.onCompleted.addListener(
  (details) => {
    const rec = pendingCaptures.get(details.requestId);
    if (!rec) return;
    pendingCaptures.delete(details.requestId);
    if (!captureMode) return;

    metrics.captureCount += 1;
    chrome.storage.local.set({ metrics });
    fetch(`${AGENT_HTTP_BASE}/api/ext/netlog`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ ...rec, statusCode: details.statusCode }),
    }).catch(() => {});
  },
  { urls: CAPTURE_URLS },
);

chrome.webRequest.onErrorOccurred.addListener(
  (details) => {
    pendingCaptures.delete(details.requestId);
  },
  { urls: CAPTURE_URLS },
);

// ─── WebSocket & Callback Transport ──────────────────────────

async function getTabSummary() {
  const tabs = await chrome.tabs.query({ url: MUSE_URLS });
  return tabs.map((t) => ({
    tabId: t.id,
    url: t.url,
    discarded: Boolean(t.discarded),
    active: Boolean(t.active),
  }));
}

function getExtensionVersion() {
  const m = chrome.runtime.getManifest();
  return m.version_name || m.version;
}

function stopHeartbeat() {
  if (heartbeatTimer !== null) {
    clearInterval(heartbeatTimer);
    heartbeatTimer = null;
  }
}

function startHeartbeat() {
  stopHeartbeat();
  heartbeatTimer = setInterval(() => {
    if (ws?.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify({ type: 'ping' }));
    } else {
      stopHeartbeat();
    }
  }, 20000);
}

async function isAgentServerReachable() {
  const ctrl = typeof AbortController === 'function' ? new AbortController() : null;
  const timer = ctrl ? setTimeout(() => ctrl.abort(), 1500) : null;
  try {
    const resp = await fetch(`${AGENT_HTTP_BASE}/health`, {
      method: 'GET',
      cache: 'no-store',
      signal: ctrl?.signal,
    });
    return Boolean(resp?.ok);
  } catch {
    return false;
  } finally {
    if (timer !== null) clearTimeout(timer);
  }
}

function connectToAgent() {
  if (manualDisconnect) return Promise.resolve();
  if (ws?.readyState === WebSocket.CONNECTING || ws?.readyState === WebSocket.OPEN) {
    return Promise.resolve();
  }
  if (connectInFlight) return connectInFlight;

  connectInFlight = (async () => {
    const reachable = await isAgentServerReachable();
    if (!reachable || manualDisconnect) {
      setState('off');
      if (!manualDisconnect) scheduleReconnect();
      return;
    }
    if (ws?.readyState === WebSocket.CONNECTING || ws?.readyState === WebSocket.OPEN) return;

    try {
      ws = new WebSocket(AGENT_WS_URL);
    } catch (e) {
      console.error('[MuseKit] WS connect error:', e);
      setState('off');
      scheduleReconnect();
      return;
    }

    ws.onopen = async () => {
      console.log('[MuseKit] Connected to server');
      chrome.alarms.clear('reconnect');
      setState('idle');
      startHeartbeat();

      const statusSnap = await probeActiveTabStatus({ includeStorage: true, fetchSession: true });

      if (ws?.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({
          type: 'extension_ready',
          profileId,
          extensionVersion: getExtensionVersion(),
          captureMode,
          ...statusSnap,
        }));
      }
    };

    ws.onmessage = async ({ data }) => {
      try {
        const msg = JSON.parse(data);
        if (msg.type === 'callback_secret') {
          callbackSecret = msg.secret;
          await chrome.storage.local.set({ callbackSecret });
          return;
        }
        if (msg.type === 'set_capture_mode') {
          captureMode = Boolean(msg.enabled);
          await chrome.storage.local.set({ captureMode });
          const tabs = await chrome.tabs.query({ url: MUSE_URLS });
          for (const t of tabs) {
            chrome.tabs.sendMessage(t.id, { type: 'SET_CAPTURE_MODE', enabled: captureMode }).catch(() => {});
          }
          chrome.runtime.sendMessage({ type: 'STATUS_PUSH' }).catch(() => {});
          return;
        }
        if (msg.type === 'pong') return;

        if (msg.method === 'probe_tab') await handleProbeTab(msg);
        else if (msg.method === 'sync_session') await handleSyncSession(msg);
        else if (msg.method === 'reload_extension') {
          if (chrome.runtime?.reload) {
            setTimeout(() => chrome.runtime.reload(), 50);
          }
          return;
        }
        else if (msg.method === 'probe_ui') await handleProbeUi(msg);
        else if (msg.method === 'scan_images') await handleScanImages(msg);
        else if (msg.method === 'delete_side_chat') await handleDeleteSideChat(msg);
        else if (msg.method === 'api_fetch') await handleApiFetch(msg);
        else if (msg.method === 'fetch_media') await handleFetchMedia(msg);
        else if (msg.method === 'run_turn' || msg.method === 'muse_stream') await handleStreamTurn(msg);
      } catch (e) {
        console.error('[MuseKit] Message error:', e);
      }
    };

    ws.onclose = () => {
      stopHeartbeat();
      setState('off');
      if (!manualDisconnect) scheduleReconnect();
    };

    ws.onerror = () => {
      metrics.lastError = 'WS_ERROR';
      chrome.storage.local.set({ metrics });
    };
  })().finally(() => {
    connectInFlight = null;
  });

  return connectInFlight;
}

function scheduleReconnect() {
  chrome.alarms.create('reconnect', { delayInMinutes: 0.083 });
}

function keepAlive() {
  if (ws?.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify({ type: 'ping' }));
    if (state === 'idle') {
      void pushTabStatus({ syncSession: false });
    }
  } else {
    connectToAgent();
  }
}

async function sendCallback(msg) {
  const headers = { 'Content-Type': 'application/json' };
  if (callbackSecret) headers['X-Callback-Secret'] = callbackSecret;
  try {
    const resp = await fetch(`${AGENT_HTTP_BASE}/api/ext/callback`, {
      method: 'POST',
      headers,
      body: JSON.stringify(msg),
    });
    if (resp.ok) return;
  } catch { /* fallback to WS below */ }

  if (ws?.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(msg));
  }
}

// ─── Tab Lookup, Revival & Page Bridge ───────────────────────

async function reviveTabIfNeeded(tab) {
  if (!tab?.discarded) return tab;
  try {
    await chrome.tabs.reload(tab.id);
    await sleep(2500);
    return await chrome.tabs.get(tab.id);
  } catch {
    return null;
  }
}

async function resolveMuseTab({ createIfMissing = true } = {}) {
  const tabs = await chrome.tabs.query({ url: MUSE_URLS });
  let candidate = tabs.find((t) => t.active && !t.discarded) || tabs.find((t) => !t.discarded) || tabs[0];

  if (!candidate) {
    if (!createIfMissing) return { error: 'NO_MUSE_TAB' };
    try {
      const opened = await chrome.tabs.create({ url: MUSE_APP_URL, active: false });
      await sleep(4000);
      candidate = opened?.id ? await chrome.tabs.get(opened.id).catch(() => null) : null;
    } catch (e) {
      return { error: e?.message || 'NO_MUSE_TAB' };
    }
  }
  if (!candidate) return { error: 'NO_MUSE_TAB' };
  const revived = await reviveTabIfNeeded(candidate);
  if (!revived) return { error: 'TAB_DISCARDED' };
  return { tab: revived };
}

async function ensureScriptsInjected(tabId) {
  await chrome.scripting.executeScript({
    target: { tabId },
    world: 'MAIN',
    files: ['page_runner.js'],
  });
  await chrome.scripting.executeScript({
    target: { tabId },
    files: ['content.js'],
  });
  await sleep(150);
}

async function sendPageCommand(tabId, action, params = {}, timeoutMs = 30000) {
  const requestId = crypto.randomUUID();
  try {
    return await chrome.tabs.sendMessage(tabId, {
      type: 'PAGE_CMD',
      requestId,
      action,
      params,
      timeoutMs,
    });
  } catch (err) {
    const msg = err?.message || '';
    const needInject =
      msg.includes('Receiving end does not exist') ||
      msg.includes('Could not establish connection');
    if (!needInject) throw err;

    await ensureScriptsInjected(tabId);
    return await chrome.tabs.sendMessage(tabId, {
      type: 'PAGE_CMD',
      requestId,
      action,
      params,
      timeoutMs,
    });
  }
}

// ─── RPC & Stream Handlers ───────────────────────────────────

async function handleProbeTab(msg) {
  const { id } = msg;
  const cookies = await readMuseCookies();
  const resolved = await resolveMuseTab({ createIfMissing: false });
  if (resolved.error) {
    await sendCallback({
      id,
      status: 200,
      data: {
        ok: true,
        hasTab: false,
        error: resolved.error,
        cookies,
      },
    });
    return;
  }
  try {
    const res = await sendPageCommand(resolved.tab.id, 'probe_muse', { fetchSession: true }, 15000);
    if (res?.error) {
      await sendCallback({ id, status: 502, error: res.error });
    } else {
      await sendCallback({ id, status: 200, data: { ...res, cookies } });
    }
  } catch (e) {
    await sendCallback({ id, status: 500, error: e?.message || 'PROBE_FAILED' });
  }
}

async function handleSyncSession(msg) {
  const { id } = msg;
  try {
    const snap = await probeActiveTabStatus({ includeStorage: true, fetchSession: true });
    await sendCallback({ id, status: 200, data: snap });
  } catch (e) {
    await sendCallback({ id, status: 500, error: e?.message || 'SYNC_SESSION_FAILED' });
  }
}

async function handleApiFetch(msg) {
  const { id, params } = msg;
  setState('running');
  metrics.requestCount += 1;
  addLog({
    id,
    type: `API:${params?.method || 'GET'}`,
    time: new Date().toISOString(),
    status: 'processing',
    error: null,
  });

  try {
    const resolved = await resolveMuseTab({ createIfMissing: true });
    if (resolved.error) throw new Error(resolved.error);
    const out = await sendPageCommand(resolved.tab.id, 'api_fetch', params || {}, 60000);
    if (out?.error) throw new Error(out.error);

    metrics.successCount += 1;
    metrics.lastError = null;
    updateLog(id, { status: 'success', httpStatus: out.status });
    await sendCallback({ id, status: out.status || 200, data: out });
  } catch (e) {
    const err = e?.message || 'API_FETCH_FAILED';
    metrics.failedCount += 1;
    metrics.lastError = err;
    updateLog(id, { status: 'failed', error: err });
    await sendCallback({ id, status: 502, error: err });
  } finally {
    chrome.storage.local.set({ metrics });
    setState('idle');
  }
}

async function handleProbeUi(msg) {
  const { id, params } = msg;
  const resolved = await resolveMuseTab({ createIfMissing: false });
  if (resolved.error) {
    await sendCallback({ id, status: 503, error: resolved.error });
    return;
  }
  try {
    const res = await sendPageCommand(resolved.tab.id, 'probe_ui', params || {}, 15000);
    if (res?.error) {
      await sendCallback({ id, status: 502, error: res.error });
    } else {
      await sendCallback({ id, status: 200, data: res });
    }
  } catch (e) {
    await sendCallback({ id, status: 500, error: e?.message || 'PROBE_UI_FAILED' });
  }
}

async function handleScanImages(msg) {
  const { id } = msg;
  const resolved = await resolveMuseTab({ createIfMissing: false });
  if (resolved.error) {
    await sendCallback({ id, status: 503, error: resolved.error });
    return;
  }
  try {
    const res = await sendPageCommand(resolved.tab.id, 'scan_images', {}, 15000);
    if (res?.error) {
      await sendCallback({ id, status: 502, error: res.error });
    } else {
      await sendCallback({ id, status: 200, data: res });
    }
  } catch (e) {
    await sendCallback({ id, status: 500, error: e?.message || 'SCAN_IMAGES_FAILED' });
  }
}

async function handleDeleteSideChat(msg) {
  const { id, params } = msg;
  const resolved = await resolveMuseTab({ createIfMissing: false });
  if (resolved.error) {
    await sendCallback({ id, status: 503, error: resolved.error });
    return;
  }
  try {
    const res = await sendPageCommand(resolved.tab.id, 'delete_side_chat', params || {}, 15000);
    await sendCallback({ id, status: 200, data: res });
  } catch (e) {
    await sendCallback({ id, status: 500, error: e?.message || 'DELETE_SIDE_CHAT_FAILED' });
  }
}

async function handleFetchMedia(msg) {
  const { id, params } = msg;
  const url = params?.url;
  setState('running');
  try {
    if (!url || (!url.startsWith('https://') && !url.startsWith('blob:'))) {
      throw new Error('INVALID_MEDIA_URL');
    }
    // blob: URLs and Noise-backed blobs live inside the muse.ai page context
    if (url.startsWith('blob:')) {
      const resolved = await resolveMuseTab({ createIfMissing: false });
      if (resolved.error) throw new Error(resolved.error);
      const out = await sendPageCommand(resolved.tab.id, 'fetch_media', params, 60000);
      if (out?.error) throw new Error(out.error);
      await sendCallback({ id, status: out.status || 200, data: out });
      return;
    }

    const resp = await fetch(url, { credentials: 'include' });
    if (!resp.ok) {
      throw new Error(`MEDIA_HTTP_${resp.status}`);
    }
    const buf = await resp.arrayBuffer();
    const mimeType = resp.headers.get('content-type') || 'image/webp';
    await sendCallback({
      id,
      status: resp.status,
      data: {
        status: resp.status,
        mimeType,
        size: buf.byteLength,
        base64: arrayBufferToBase64(buf),
      },
    });
  } catch (e) {
    await sendCallback({ id, status: 502, error: e?.message || 'FETCH_MEDIA_FAILED' });
  } finally {
    setState('idle');
  }
}

async function waitForTabLoad(tabId, timeoutMs = 15000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    const tab = await chrome.tabs.get(tabId).catch(() => null);
    if (!tab) return false;
    if (tab.status === 'complete') return true;
    await sleep(250);
  }
  return false;
}

async function resetTabToFreshMuse(tab) {
  await chrome.tabs.update(tab.id, { url: MUSE_APP_URL });
  await waitForTabLoad(tab.id, 15000);
  await sleep(1200);
}

const RECOVERABLE_TURN_ERRORS = new Set([
  'NEW_CHAT_NAVIGATION_TIMEOUT',
  'PROMPT_SUBMIT_NOT_CONFIRMED',
  'SEND_BUTTON_NOT_READY',
  'DIRTY_COMPOSER_NEEDS_RESET',
]);

async function handleStreamTurn(msg) {
  const { id, params } = msg;
  setState('running');
  metrics.requestCount += 1;
  addLog({
    id,
    type: params?.createImage ? 'GEN_IMAGE' : 'CHAT_TURN',
    time: new Date().toISOString(),
    status: 'processing',
    error: null,
  });

  const runAttempt = async (tab, allowNavRecover) => {
    let port = null;
    let finished = false;
    const openPort = async () => chrome.tabs.connect(tab.id, { name: 'muse-stream' });
    try {
      port = await openPort();
    } catch {
      await ensureScriptsInjected(tab.id);
      port = await openPort();
    }

    return await new Promise((resolve) => {
      port.onMessage.addListener(async (pMsg) => {
        if (pMsg.type === 'STREAM_CHUNK') {
          if (ws?.readyState === WebSocket.OPEN) {
            ws.send(JSON.stringify({
              type: 'stream_chunk',
              id,
              seq: pMsg.seq,
              chunk: pMsg.chunk,
            }));
          }
        } else if (pMsg.type === 'STREAM_DONE') {
          finished = true;
          metrics.successCount += 1;
          metrics.lastError = null;
          chrome.storage.local.set({ metrics });
          updateLog(id, { status: 'success', httpStatus: pMsg.status });
          setState('idle');
          await sendCallback({
            id,
            done: true,
            status: pMsg.status,
            totalChunks: pMsg.totalChunks,
            data: pMsg.data || null,
          });
          try { port?.disconnect(); } catch {}
          resolve({ recover: false });
        } else if (pMsg.type === 'STREAM_ERROR') {
          finished = true;
          try { port?.disconnect(); } catch {}
          if (allowNavRecover && RECOVERABLE_TURN_ERRORS.has(pMsg.error)) {
            resolve({ recover: true });
            return;
          }
          metrics.failedCount += 1;
          metrics.lastError = pMsg.error;
          chrome.storage.local.set({ metrics });
          updateLog(id, { status: 'failed', error: pMsg.error });
          setState('idle');
          await sendCallback({ id, done: true, status: pMsg.status || 502, error: pMsg.error });
          resolve({ recover: false });
        }
      });

      port.onDisconnect.addListener(async () => {
        if (finished) return;
        finished = true;
        const err = 'TAB_STREAM_PORT_DISCONNECTED';
        metrics.failedCount += 1;
        metrics.lastError = err;
        chrome.storage.local.set({ metrics });
        updateLog(id, { status: 'failed', error: err });
        setState('idle');
        await sendCallback({ id, done: true, status: 502, error: err });
        resolve({ recover: false });
      });

      port.postMessage({
        type: 'RUN_TURN_START',
        id,
        params,
      });
    });
  };

  try {
    const resolved = await resolveMuseTab({ createIfMissing: true });
    if (resolved.error) throw new Error(resolved.error);
    const tab = resolved.tab;

    const first = await runAttempt(tab, !params?.sessionId);
    if (first?.recover) {
      await resetTabToFreshMuse(tab);
      await runAttempt(tab, false);
    }
  } catch (e) {
    const err = e?.message || 'STREAM_START_FAILED';
    metrics.failedCount += 1;
    metrics.lastError = err;
    chrome.storage.local.set({ metrics });
    updateLog(id, { status: 'failed', error: err });
    setState('idle');
    await sendCallback({ id, done: true, status: 502, error: err });
  }
}

// ─── Popup & Side Panel Runtime Messages ─────────────────────

chrome.runtime.onMessage.addListener((msg, _, reply) => {
  if (msg.type === 'STATUS') {
    getTabSummary().then((tabs) => {
      reply({
        connected: ws?.readyState === WebSocket.OPEN,
        state,
        profileId,
        extensionVersion: getExtensionVersion(),
        captureMode,
        manualDisconnect,
        metrics,
        tabs,
        cookies: lastCookieSummary,
      });
    });
    return true;
  }

  if (msg.type === 'GET_CAPTURE_MODE') {
    reply({ captureMode });
    return false;
  }

  if (msg.type === 'NETLOG_CAPTURE') {
    if (captureMode && msg.payload) {
      metrics.captureCount += 1;
      chrome.storage.local.set({ metrics });
      fetch(`${AGENT_HTTP_BASE}/api/ext/netlog`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(msg.payload),
      }).catch(() => {});
    }
    reply({ ok: true });
    return false;
  }

  if (msg.type === 'SET_CAPTURE_MODE') {
    captureMode = Boolean(msg.enabled);
    chrome.storage.local.set({ captureMode });
    chrome.tabs.query({ url: MUSE_URLS }).then((tabs) => {
      for (const t of tabs) {
        chrome.tabs.sendMessage(t.id, { type: 'SET_CAPTURE_MODE', enabled: captureMode }).catch(() => {});
      }
    });
    fetch(`${AGENT_HTTP_BASE}/api/ext/capture-mode`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ enabled: captureMode }),
    }).catch(() => {});
    reply({ ok: true, captureMode });
    return true;
  }

  if (msg.type === 'PROBE_TAB') {
    Promise.all([readMuseCookies(), resolveMuseTab({ createIfMissing: false })]).then(async ([cookies, resolved]) => {
      if (resolved.error) {
        reply({ error: resolved.error, cookiesCount: cookies.length });
        return;
      }
      const res = await sendPageCommand(resolved.tab.id, 'probe_muse', { fetchSession: true }, 15000).catch((e) => ({
        error: e?.message || 'PROBE_FAILED',
      }));
      reply({ ...res, cookiesCount: cookies.length, cookieNames: cookies.map((c) => c.name) });
    });
    return true;
  }

  if (msg.type === 'SYNC_SESSION') {
    pushTabStatus({ syncSession: true }).then((snap) => {
      reply({ ok: true, ...snap });
    }).catch((e) => reply({ error: e?.message || 'SYNC_FAILED' }));
    return true;
  }

  if (msg.type === 'OPEN_MUSE_TAB') {
    chrome.tabs.query({ url: MUSE_URLS }).then((tabs) => {
      if (tabs.length) {
        chrome.tabs.update(tabs[0].id, { active: true });
        reply({ ok: true, tabId: tabs[0].id });
      } else {
        chrome.tabs.create({ url: MUSE_APP_URL })
          .then((tab) => reply({ ok: true, tabId: tab.id }))
          .catch((e) => reply({ error: e.message }));
      }
    });
    return true;
  }

  if (msg.type === 'RECONNECT') {
    manualDisconnect = false;
    connectToAgent();
    reply({ ok: true });
    return true;
  }

  if (msg.type === 'DISCONNECT') {
    manualDisconnect = true;
    if (ws) ws.close();
    reply({ ok: true });
    return true;
  }

  if (msg.type === 'REQUEST_LOG') {
    reply({ log: requestLog });
    return true;
  }

  return false;
});

async function probeActiveTabStatus({ includeStorage = true, fetchSession = false } = {}) {
  const [tabs, cookies] = await Promise.all([getTabSummary(), readMuseCookies()]);
  let authenticated = null;
  let userHint = null;
  let composerReady = false;
  let localStorage = {};
  let sessionStorage = {};
  let sessionInfo = null;
  let userAgent = null;

  const probeTarget = tabs.find((t) => t.active && !t.discarded) || tabs.find((t) => !t.discarded);
  if (probeTarget) {
    const probe = await sendPageCommand(
      probeTarget.tabId,
      'probe_muse',
      { includeStorage, fetchSession },
      8000,
    ).catch(() => null);
    if (probe && !probe.error) {
      if (typeof probe.authenticated === 'boolean') authenticated = probe.authenticated;
      if (probe.userHint) userHint = probe.userHint;
      if (typeof probe.composerReady === 'boolean') composerReady = probe.composerReady;
      if (probe.localStorage) localStorage = probe.localStorage;
      if (probe.sessionStorage) sessionStorage = probe.sessionStorage;
      if (probe.sessionInfo) sessionInfo = probe.sessionInfo;
      if (probe.userAgent) userAgent = probe.userAgent;
    }
  }
  return {
    tabs,
    cookies,
    authenticated,
    userHint,
    composerReady,
    localStorage,
    sessionStorage,
    sessionInfo,
    userAgent,
  };
}

async function pushTabStatus({ syncSession = true } = {}) {
  const statusSnap = await probeActiveTabStatus({
    includeStorage: syncSession,
    fetchSession: syncSession,
  });
  if (ws?.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify({ type: 'session_sync', profileId, ...statusSnap }));
  } else {
    const headers = { 'Content-Type': 'application/json' };
    if (callbackSecret) headers['X-Callback-Secret'] = callbackSecret;
    await fetch(`${AGENT_HTTP_BASE}/api/ext/session-sync`, {
      method: 'POST',
      headers,
      body: JSON.stringify({ profileId, ...statusSnap }),
    }).catch(() => {});
  }
  return statusSnap;
}

chrome.tabs.onUpdated.addListener((tabId, changeInfo, tab) => {
  if (changeInfo.status === 'complete' && tab?.url?.startsWith('https://muse.ai/')) {
    void pushTabStatus({ syncSession: true });
  }
});

chrome.tabs.onRemoved.addListener(() => {
  void pushTabStatus({ syncSession: false });
});

console.log('[MuseKit] Service worker loaded');
