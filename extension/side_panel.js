const API_BASE = 'http://127.0.0.1:8773';
const DASHBOARD_WS_URL = 'ws://127.0.0.1:8773/ws/dashboard';

const wsStatus = document.getElementById('wsStatus');
const extVersionEl = document.getElementById('extVersion');
const captureToggle = document.getElementById('captureToggle');
const profilesBox = document.getElementById('profilesBox');
const profileCount = document.getElementById('profileCount');
const capturesBox = document.getElementById('capturesBox');
const capCount = document.getElementById('capCount');
const logBox = document.getElementById('logBox');

let panelWs = null;

function escapeHtml(str) {
  return String(str ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;');
}

function renderProfiles(profiles) {
  const list = profiles || [];
  profileCount.textContent = String(list.length);
  if (!list.length) {
    profilesBox.innerHTML = '<div class="muted">Không có profile nào đang kết nối.</div>';
    return;
  }
  profilesBox.innerHTML = list.map((p) => {
    const tabs = (p.tabs || []).map((t) => `${t.active ? 'active' : 'bg'}${t.discarded ? ' (discarded)' : ''}`).join(', ') || 'no tab';
    const ver = p.extension_version ? `v${escapeHtml(p.extension_version)}` : 'v?';
    const cookiesCount = (p.cookie_names || []).length;
    const lsCount = (p.local_storage_keys || []).length;
    const ssCount = (p.session_storage_keys || []).length;
    return `<div class="log-item">
      <div><strong>${escapeHtml(p.label)}</strong> <span class="muted">${escapeHtml((p.profile_id || '').slice(0, 8))} · ${ver}</span></div>
      <div class="muted">auth=${escapeHtml(p.authenticated)} · cookies=${cookiesCount} · LS=${lsCount} · SS=${ssCount}</div>
      <div class="muted">tabs: ${escapeHtml(tabs)} · reqs: ${p.request_count || 0}</div>
    </div>`;
  }).join('');
}

async function loadCaptures() {
  try {
    const resp = await fetch(`${API_BASE}/api/ext/captures`);
    if (!resp.ok) return;
    const data = await resp.json();
    const items = data.captures || [];
    capCount.textContent = String(items.length);
    if (!items.length) {
      capturesBox.innerHTML = '<div class="muted">Chưa có bản capture nào.</div>';
      return;
    }
    capturesBox.innerHTML = items.slice(0, 20).map((c) => {
      return `<div class="log-item">
        <div><span class="tag tag-ok">${escapeHtml(c.kind)}</span><strong>${escapeHtml(c.path)}</strong> <span class="muted">${escapeHtml(c.status_code ?? '')}</span></div>
        <div class="muted">${escapeHtml(c.file)}</div>
      </div>`;
    }).join('');
  } catch { /* ignore */ }
}

function renderLogs(logs) {
  if (!logs?.length) {
    logBox.innerHTML = '<div class="muted">Chưa có request nào.</div>';
    return;
  }
  logBox.innerHTML = logs.slice(0, 30).map((l) => {
    const cls = l.status === 'success' ? 'tag-ok' : l.status === 'failed' ? 'tag-fail' : 'tag-run';
    return `<div class="log-item">
      <span class="tag ${cls}">${escapeHtml(l.status)}</span>
      <strong>${escapeHtml(l.type)}</strong>
      ${l.error ? `<div class="muted">${escapeHtml(l.error)}</div>` : ''}
    </div>`;
  }).join('');
}

function connectPanelWs() {
  if (panelWs && panelWs.readyState <= WebSocket.OPEN) return;
  try {
    panelWs = new WebSocket(DASHBOARD_WS_URL);
  } catch {
    setTimeout(connectPanelWs, 3000);
    return;
  }
  panelWs.onmessage = ({ data }) => {
    try {
      const msg = JSON.parse(data);
      if (msg.type === 'snapshot') {
        renderProfiles(msg.profiles);
      } else if (msg.type === 'profiles_updated') {
        renderProfiles(msg.data?.profiles);
      } else if (msg.type === 'capture_recorded') {
        void loadCaptures();
      } else if (msg.type === 'capture_mode_changed') {
        captureToggle.checked = Boolean(msg.data?.enabled);
      }
    } catch { /* ignore */ }
  };
  panelWs.onclose = () => setTimeout(connectPanelWs, 3000);
}

function refreshExtensionState() {
  chrome.runtime.sendMessage({ type: 'STATUS' }, (res) => {
    if (!res) return;
    wsStatus.textContent = res.connected ? `Connected (${res.state})` : 'Offline';
    wsStatus.className = `pill ${res.connected ? 'ok' : 'off'}`;
    const manifest = chrome.runtime?.getManifest?.();
    extVersionEl.textContent = res.extensionVersion || manifest?.version_name || manifest?.version || '-';
    captureToggle.checked = Boolean(res.captureMode);
  });
  chrome.runtime.sendMessage({ type: 'REQUEST_LOG' }, (res) => {
    if (res?.log) renderLogs(res.log);
  });
}

captureToggle.addEventListener('change', () => {
  chrome.runtime.sendMessage({ type: 'SET_CAPTURE_MODE', enabled: captureToggle.checked }, refreshExtensionState);
});

document.getElementById('btnSync').addEventListener('click', () => {
  chrome.runtime.sendMessage({ type: 'SYNC_SESSION' }, () => refreshExtensionState());
});

document.getElementById('btnProbe').addEventListener('click', () => {
  chrome.runtime.sendMessage({ type: 'PROBE_TAB' }, (res) => {
    alert(JSON.stringify(res, null, 2));
  });
});

document.getElementById('btnRefreshCaptures').addEventListener('click', loadCaptures);
document.getElementById('btnClearCaptures').addEventListener('click', async () => {
  await fetch(`${API_BASE}/api/ext/captures`, { method: 'DELETE' }).catch(() => {});
  void loadCaptures();
});

chrome.runtime.onMessage.addListener((msg) => {
  if (msg.type === 'STATUS_PUSH') refreshExtensionState();
  if (msg.type === 'REQUEST_LOG_UPDATE') renderLogs(msg.log);
});

refreshExtensionState();
void loadCaptures();
connectPanelWs();
