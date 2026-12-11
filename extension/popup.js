const wsBadge = document.getElementById('wsBadge');
const extVersionEl = document.getElementById('extVersion');
const profileIdEl = document.getElementById('profileId');
const tabCountEl = document.getElementById('tabCount');
const cookieInfoEl = document.getElementById('cookieInfo');
const reqStatsEl = document.getElementById('reqStats');
const captureToggle = document.getElementById('captureToggle');
const captureCountEl = document.getElementById('captureCount');
const probeOut = document.getElementById('probeOut');

function renderStatus(res) {
  if (!res) return;
  wsBadge.textContent = res.connected ? `Connected (${res.state})` : 'Offline';
  wsBadge.className = `badge ${res.connected ? 'ok' : 'off'}`;
  const manifest = chrome.runtime?.getManifest?.();
  extVersionEl.textContent = res.extensionVersion || manifest?.version_name || manifest?.version || '-';
  profileIdEl.textContent = res.profileId ? res.profileId.slice(0, 8) : '-';
  tabCountEl.textContent = String((res.tabs || []).length);
  const ck = res.cookies || {};
  cookieInfoEl.textContent = ck.count ? `${ck.count} (${ck.hasSessionCookie ? 'hatch_sess OK' : 'no sess'})` : '0';
  const m = res.metrics || {};
  reqStatsEl.textContent = `${m.successCount || 0} / ${m.failedCount || 0}`;
  captureToggle.checked = Boolean(res.captureMode);
  captureCountEl.textContent = String(m.captureCount || 0);
}

function refresh() {
  chrome.runtime.sendMessage({ type: 'STATUS' }, renderStatus);
}

captureToggle.addEventListener('change', () => {
  chrome.runtime.sendMessage({ type: 'SET_CAPTURE_MODE', enabled: captureToggle.checked }, refresh);
});

document.getElementById('btnOpenMuse').addEventListener('click', () => {
  chrome.runtime.sendMessage({ type: 'OPEN_MUSE_TAB' });
});

document.getElementById('btnSyncSession').addEventListener('click', () => {
  probeOut.textContent = 'Đang đồng bộ cookies, session, localStorage, sessionStorage...';
  chrome.runtime.sendMessage({ type: 'SYNC_SESSION' }, (res) => {
    const summary = res ? {
      ok: res.ok,
      authenticated: res.authenticated,
      composerReady: res.composerReady,
      cookiesCount: (res.cookies || []).length,
      localStorageKeys: Object.keys(res.localStorage || {}),
      sessionStorageKeys: Object.keys(res.sessionStorage || {}),
      vm_name: res.sessionInfo?.vm_name || null,
      status: res.sessionInfo?.status || null,
    } : null;
    probeOut.textContent = JSON.stringify(summary, null, 2);
    refresh();
  });
});

document.getElementById('btnProbe').addEventListener('click', () => {
  probeOut.textContent = 'Đang kiểm tra /api/session & DOM trên muse.ai...';
  chrome.runtime.sendMessage({ type: 'PROBE_TAB' }, (res) => {
    probeOut.textContent = JSON.stringify(res, null, 2);
  });
});

document.getElementById('btnSidePanel').addEventListener('click', async () => {
  const [tab] = await chrome.tabs.query({ active: true, currentWindow: true });
  if (tab?.windowId && chrome.sidePanel?.open) {
    await chrome.sidePanel.open({ windowId: tab.windowId });
    window.close();
  }
});

document.getElementById('btnReconnect').addEventListener('click', () => {
  chrome.runtime.sendMessage({ type: 'RECONNECT' }, () => setTimeout(refresh, 400));
});

chrome.runtime.onMessage.addListener((msg) => {
  if (msg.type === 'STATUS_PUSH') refresh();
});

refresh();
