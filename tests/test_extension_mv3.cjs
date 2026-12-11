const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const manifest = JSON.parse(
  fs.readFileSync(path.join(__dirname, '..', 'extension', 'manifest.json'), 'utf8'),
);
const source = fs.readFileSync(
  path.join(__dirname, '..', 'extension', 'background.js'),
  'utf8',
);

assert.match(manifest.version, /^\d+(?:\.\d+){1,3}$/);
for (const part of manifest.version.split('.')) {
  assert.ok(!(part.length > 1 && part.startsWith('0')), `Manifest version segment '${part}' must not have leading zeros`);
}
assert.ok(manifest.version_name, 'Expected extension/manifest.json to define version_name');
assert.ok(manifest.permissions.includes('cookies'), 'Expected cookies permission for Muse session sync');

const sockets = [];
const fetchCalls = [];
const stored = {
  profileId: 'muse-prof-test-1',
  callbackSecret: 'secret-muse-123',
  captureMode: false,
};

class FakeWebSocket {
  static CONNECTING = 0;
  static OPEN = 1;

  constructor(url) {
    this.url = url;
    this.readyState = FakeWebSocket.CONNECTING;
    this.messages = [];
    sockets.push(this);
  }

  send(raw) {
    this.messages.push(JSON.parse(raw));
  }
}

function eventBucket() {
  return { addListener() {} };
}

let reloadCalled = 0;

const chrome = {
  action: {
    setBadgeBackgroundColor: async () => {},
    setBadgeText: async () => {},
  },
  alarms: {
    clear() {},
    create() {},
    onAlarm: eventBucket(),
  },
  cookies: {
    getAll: async () => [
      { name: 'hatch_sess', value: 'cookie-val', domain: '.muse.ai', path: '/', secure: true, httpOnly: true },
    ],
    onChanged: eventBucket(),
  },
  runtime: {
    getManifest: () => manifest,
    onInstalled: eventBucket(),
    onMessage: eventBucket(),
    onStartup: eventBucket(),
    reload: () => { reloadCalled += 1; },
    sendMessage: async () => {},
  },
  scripting: { executeScript: async () => {} },
  storage: {
    local: {
      get: async () => ({ ...stored }),
      set: async (obj) => Object.assign(stored, obj),
    },
  },
  tabs: {
    connect: () => ({
      onMessage: { addListener() {} },
      onDisconnect: { addListener() {} },
      postMessage() {},
      disconnect() {},
    }),
    create: async () => ({ id: 10, discarded: false }),
    get: async (id) => ({ id, discarded: false, status: 'complete', url: 'https://muse.ai/' }),
    query: async () => [{ id: 1, url: 'https://muse.ai/', active: true, discarded: false }],
    reload: async () => {},
    sendMessage: async () => ({
      ok: true,
      authenticated: true,
      composerReady: true,
      localStorage: { 'hatch:debug:device-id': 'dev-1' },
      sessionStorage: { hatch_saved_account_registered: '1' },
      sessionInfo: { status: 'assigned', vm_name: 'vm-1' },
      userAgent: 'FakeChrome',
    }),
    update: async () => {},
    onUpdated: eventBucket(),
    onRemoved: eventBucket(),
  },
  webRequest: {
    onBeforeRequest: eventBucket(),
    onBeforeSendHeaders: eventBucket(),
    onCompleted: eventBucket(),
    onErrorOccurred: eventBucket(),
  },
};

const context = vm.createContext({
  AbortController,
  URL,
  URLSearchParams,
  WebSocket: FakeWebSocket,
  chrome,
  clearInterval() {},
  clearTimeout() {},
  console,
  crypto: { randomUUID: () => 'uuid-muse-1' },
  fetch: async (url, init) => {
    fetchCalls.push({ url, init });
    return { ok: true };
  },
  setInterval: () => 1,
  setTimeout: (fn) => { if (typeof fn === 'function') fn(); return 1; },
});

vm.runInContext(source, context, { filename: 'background.js' });

(async () => {
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(sockets.length, 1);
  assert.equal(sockets[0].url, 'ws://127.0.0.1:9773');

  sockets[0].readyState = FakeWebSocket.OPEN;
  await sockets[0].onopen();
  const readyMsg = sockets[0].messages[0];
  assert.equal(readyMsg.type, 'extension_ready');
  assert.equal(readyMsg.profileId, 'muse-prof-test-1');
  assert.equal(readyMsg.extensionVersion, manifest.version_name);
  assert.equal(readyMsg.authenticated, true);
  assert.equal(readyMsg.cookies[0].name, 'hatch_sess');
  assert.equal(readyMsg.localStorage['hatch:debug:device-id'], 'dev-1');
  assert.equal(readyMsg.sessionStorage.hatch_saved_account_registered, '1');

  await sockets[0].onmessage({
    data: JSON.stringify({ id: 'req-muse-1', method: 'probe_tab', params: {} }),
  });
  const cb = fetchCalls.find((c) => c.url === 'http://127.0.0.1:8773/api/ext/callback');
  assert.ok(cb, 'Expected HTTP callback to :8773');
  assert.equal(cb.init.headers['X-Callback-Secret'], 'secret-muse-123');

  await sockets[0].onmessage({
    data: JSON.stringify({ id: 'req-reload-1', method: 'reload_extension', params: {} }),
  });
  assert.equal(reloadCalled, 1, 'Expected reload_extension command to invoke chrome.runtime.reload()');

  console.log('Muse Kit extension MV3 bootstrap & session sync test passed');
})();
