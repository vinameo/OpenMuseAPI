/**
 * Muse Kit — MAIN world page runner on muse.ai.
 *
 * Runs at `document_start` directly in the page's JS context:
 * - Intercepts `URL.createObjectURL` to keep original binary `Blob` objects (exact WebP/PNG bytes)
 * - Intercepts `TextDecoder.prototype.decode` to observe Muse Noise JSON stream events
 *   (`delta.message_start`, `delta.text_append`, `delta.presentation`, `delta.message_done`, `task.status`)
 * - Captures fetch/XHR payloads when Capture Mode is enabled
 * - Executes `probe_muse`, `api_fetch`, `scan_images`, `fetch_media`, `probe_ui`, and `run_turn`
 */
(function () {
  'use strict';

  const RUNNER_VERSION = '0.1.004';

  if (window.__museKitPageRunnerVersion === RUNNER_VERSION) return;
  if (typeof window.__museKitPageRunnerCleanup === 'function') {
    try { window.__museKitPageRunnerCleanup(); } catch {}
  }
  window.__museKitPageRunnerVersion = RUNNER_VERSION;
  const _runnerListenerAbort = new AbortController();
  window.__museKitPageRunnerCleanup = () => _runnerListenerAbort.abort();

  const activeStreams = new Map();
  let captureEnabled = Boolean(window.__museKitCaptureEnabled);

  // Store original Blobs created via URL.createObjectURL so we can extract exact full-res bytes
  const blobRegistry = window.__museKitBlobRegistry || new Map();
  window.__museKitBlobRegistry = blobRegistry;

  const noiseListeners = window.__museKitNoiseListeners || new Set();
  window.__museKitNoiseListeners = noiseListeners;

  function _emitNoiseEvent(evt) {
    for (const fn of noiseListeners) {
      try { fn(evt); } catch {}
    }
  }

  function _tryInspectDecodedText(text) {
    if (!text || text.length < 16) return;
    if (text[0] !== '{' && !text.includes('{"')) return;
    const lines = text.split('\n');
    for (const line of lines) {
      const trimmed = line.trim();
      if (!trimmed.startsWith('{') || !trimmed.endsWith('}')) continue;
      if (
        !trimmed.includes('"delta.') &&
        !trimmed.includes('"task.status"') &&
        !trimmed.includes('"activity.') &&
        !trimmed.includes('"message.') &&
        !trimmed.includes('"files.updated"') &&
        !trimmed.includes('"fs.updated"') &&
        !trimmed.includes('"session_id"') &&
        !trimmed.includes('"imagine_media"')
      ) {
        continue;
      }
      try {
        const parsed = JSON.parse(trimmed);
        if (parsed && typeof parsed === 'object') {
          _emitNoiseEvent(parsed);
          if (window.__museKitCaptureEnabled) {
            _emitCapture({
              ts: new Date().toISOString(),
              source: 'noise_decode',
              url: 'https://muse.ai/noise/stream',
              method: 'POST',
              statusCode: 200,
              headers: {},
              body: null,
              responsePreview: trimmed.slice(0, 8000),
            });
          }
        }
      } catch {
        // ignore partial or non-JSON frame
      }
    }
  }

  function _emitCapture(entry) {
    window.dispatchEvent(new CustomEvent('MUSE_CAPTURE_EVENT', { detail: entry }));
  }

  const _SAFE_REQ_HEADER = (name) => {
    const low = String(name || '').toLowerCase();
    return low === 'content-type' || low.startsWith('x-');
  };

  function _headersToSafeObj(headers) {
    const out = {};
    if (!headers) return out;
    if (headers instanceof Headers) {
      headers.forEach((v, k) => { if (_SAFE_REQ_HEADER(k)) out[k] = v; });
    } else if (Array.isArray(headers)) {
      for (const [k, v] of headers) { if (_SAFE_REQ_HEADER(k)) out[k] = v; }
    } else if (typeof headers === 'object') {
      for (const [k, v] of Object.entries(headers)) { if (_SAFE_REQ_HEADER(k)) out[k] = String(v); }
    }
    return out;
  }

  function _bodyToString(body) {
    if (body == null) return null;
    if (typeof body === 'string') return body;
    if (body instanceof URLSearchParams) return body.toString();
    if (body instanceof ArrayBuffer || ArrayBuffer.isView(body)) {
      try { return new TextDecoder('utf-8').decode(body); } catch { return null; }
    }
    return null;
  }

  if (!window.__museKitHooksInstalled) {
    window.__museKitHooksInstalled = true;

    // 1. Capture Blob instances created via URL.createObjectURL
    if (typeof URL !== 'undefined' && typeof URL.createObjectURL === 'function') {
      const _origCreateObjectURL = URL.createObjectURL;
      URL.createObjectURL = function (obj) {
        const url = _origCreateObjectURL.call(this, obj);
        try {
          if (obj instanceof Blob && obj.type?.startsWith('image/')) {
            blobRegistry.set(url, obj);
            if (blobRegistry.size > 100) {
              const oldest = blobRegistry.keys().next().value;
              blobRegistry.delete(oldest);
            }
          }
        } catch {}
        return url;
      };
    }

    // 2. Tap TextDecoder.prototype.decode for Noise RPC JSON events
    if (typeof TextDecoder !== 'undefined' && TextDecoder.prototype?.decode) {
      const _origDecode = TextDecoder.prototype.decode;
      TextDecoder.prototype.decode = function (...args) {
        const out = _origDecode.apply(this, args);
        try {
          if (noiseListeners.size > 0 || window.__museKitCaptureEnabled) {
            _tryInspectDecodedText(out);
          }
        } catch {}
        return out;
      };
    }

    // 3. Hook fetch() for Capture Mode
    const _origFetch = window.fetch;
    window.fetch = async function (...args) {
      let capMeta = null;
      if (window.__museKitCaptureEnabled) {
        try {
          const input = args[0];
          const init = args[1] || {};
          const isReq = typeof Request !== 'undefined' && input instanceof Request;
          const url = typeof input === 'string' ? input : (input?.url || '');
          const method = (init.method || (isReq ? input.method : 'GET') || 'GET').toUpperCase();
          if (url && !url.includes('127.0.0.1:8773') && !url.includes('/api/falco')) {
            let bodyPromise = Promise.resolve(_bodyToString(init.body));
            if (init.body == null && isReq) {
              try { bodyPromise = input.clone().text().catch(() => null); } catch {}
            }
            capMeta = {
              url: url.startsWith('http') ? url : new URL(url, location.origin).href,
              method,
              headers: _headersToSafeObj(init.headers || (isReq ? input.headers : null)),
              bodyPromise,
            };
          }
        } catch {}
      }

      const resp = await _origFetch.apply(this, args);
      if (capMeta) {
        try {
          const clone = resp.clone();
          Promise.all([capMeta.bodyPromise, clone.text().catch(() => null)]).then(([body, text]) => {
            _emitCapture({
              ts: new Date().toISOString(),
              source: 'fetch',
              url: capMeta.url,
              method: capMeta.method,
              statusCode: resp.status,
              headers: capMeta.headers,
              body,
              responsePreview: text ? text.slice(0, 8000) : null,
            });
          }).catch(() => {});
        } catch {}
      }
      return resp;
    };

    // 4. Hook XMLHttpRequest for Capture Mode
    const _origXhrOpen = XMLHttpRequest.prototype.open;
    const _origXhrSetHeader = XMLHttpRequest.prototype.setRequestHeader;
    const _origXhrSend = XMLHttpRequest.prototype.send;

    XMLHttpRequest.prototype.open = function (method, url, ...rest) {
      this.__mkMeta = {
        method: String(method || 'GET').toUpperCase(),
        url: String(url || ''),
        headers: {},
      };
      return _origXhrOpen.call(this, method, url, ...rest);
    };

    XMLHttpRequest.prototype.setRequestHeader = function (name, value) {
      if (this.__mkMeta && _SAFE_REQ_HEADER(name)) {
        this.__mkMeta.headers[name] = String(value);
      }
      return _origXhrSetHeader.call(this, name, value);
    };

    XMLHttpRequest.prototype.send = function (body) {
      const meta = this.__mkMeta;
      if (window.__museKitCaptureEnabled && meta && !meta.url.includes('127.0.0.1:8773')) {
        const bodyStr = _bodyToString(body);
        this.addEventListener('loadend', () => {
          if (!window.__museKitCaptureEnabled) return;
          let preview = null;
          try {
            if (typeof this.responseText === 'string') preview = this.responseText.slice(0, 8000);
          } catch {}
          _emitCapture({
            ts: new Date().toISOString(),
            source: 'xhr',
            url: meta.url.startsWith('http') ? meta.url : new URL(meta.url, location.origin).href,
            method: meta.method,
            statusCode: this.status,
            headers: meta.headers,
            body: bodyStr,
            responsePreview: preview,
          });
        });
      }
      return _origXhrSend.call(this, body);
    };
  }

  window.addEventListener('MUSE_SET_CAPTURE_MODE', (e) => {
    captureEnabled = Boolean(e.detail?.enabled);
    window.__museKitCaptureEnabled = captureEnabled;
  }, { signal: _runnerListenerAbort.signal });

  function _sleep(ms) {
    return new Promise((r) => setTimeout(r, ms));
  }

  function _isVisible(el) {
    if (!el || typeof el.getBoundingClientRect !== 'function') return false;
    const style = getComputedStyle(el);
    if (style.display === 'none' || style.visibility === 'hidden') return false;
    const r = el.getBoundingClientRect();
    return r.width > 0 && r.height > 0;
  }

  function _readStorageSnapshot(storage) {
    const out = {};
    try {
      for (let i = 0; i < storage.length; i += 1) {
        const k = storage.key(i);
        if (k != null) out[k] = storage.getItem(k);
      }
    } catch {}
    return out;
  }

  function _findInputBox() {
    return (
      document.querySelector('textarea[aria-label="Message"]') ||
      document.querySelector('textarea[data-hatch-composer-prehydration-input]') ||
      document.querySelector('textarea[placeholder*="Message" i]') ||
      document.querySelector('[role="textbox"][contenteditable="true"]')
    );
  }

  function _findSendButton() {
    return Array.from(document.querySelectorAll('button[aria-label="Send"], button[aria-label*="Send" i]'))
      .find((b) => _isVisible(b) && !b.disabled) || null;
  }

  function _findStopButton() {
    return Array.from(document.querySelectorAll('button[aria-label="Stop"], button[aria-label*="Stop" i]'))
      .find((b) => _isVisible(b)) || null;
  }

  function _findChatLog() {
    return document.querySelector('[role="log"][aria-label="Chat messages"]') || document.querySelector('[role="log"]');
  }

  function _setNativeTextareaValue(textarea, value) {
    const proto = textarea.tagName === 'TEXTAREA'
      ? HTMLTextAreaElement.prototype
      : HTMLInputElement.prototype;
    const desc = Object.getOwnPropertyDescriptor(proto, 'value');
    if (desc && typeof desc.set === 'function') {
      desc.set.call(textarea, value);
    } else {
      textarea.value = value;
    }
    textarea.dispatchEvent(new InputEvent('input', { bubbles: true, data: value, inputType: 'insertText' }));
    textarea.dispatchEvent(new Event('change', { bubbles: true }));
  }

  async function _blobToBase64(blob) {
    return await new Promise((resolve, reject) => {
      const reader = new FileReader();
      reader.onloadend = () => {
        const res = String(reader.result || '');
        const comma = res.indexOf(',');
        resolve(comma >= 0 ? res.slice(comma + 1) : res);
      };
      reader.onerror = () => reject(new Error('FILE_READER_ERROR'));
      reader.readAsDataURL(blob);
    });
  }

  function _extractImageViaCanvas(img) {
    if (!img || !img.complete || !img.naturalWidth) return null;
    const canvas = document.createElement('canvas');
    canvas.width = img.naturalWidth;
    canvas.height = img.naturalHeight;
    const ctx = canvas.getContext('2d');
    ctx.drawImage(img, 0, 0);
    const dataUrl = canvas.toDataURL('image/png');
    const comma = dataUrl.indexOf(',');
    return {
      src: img.currentSrc || img.src || '',
      mimeType: 'image/png',
      width: img.naturalWidth,
      height: img.naturalHeight,
      base64: dataUrl.slice(comma + 1),
      extractedFromCanvas: true,
    };
  }

  async function _extractImageBinary(img) {
    if (!img || !img.complete || !img.naturalWidth) return null;
    const src = img.currentSrc || img.src || '';
    const blob = blobRegistry.get(src);
    if (blob) {
      const base64 = await _blobToBase64(blob);
      return {
        src,
        mimeType: blob.type || 'image/webp',
        width: img.naturalWidth,
        height: img.naturalHeight,
        size: blob.size,
        base64,
        fromBlobRegistry: true,
      };
    }
    if (src.startsWith('blob:')) {
      try {
        const resp = await fetch(src);
        if (resp.ok) {
          const fetchedBlob = await resp.blob();
          const base64 = await _blobToBase64(fetchedBlob);
          return {
            src,
            mimeType: fetchedBlob.type || 'image/webp',
            width: img.naturalWidth,
            height: img.naturalHeight,
            size: fetchedBlob.size,
            base64,
            fromBlobFetch: true,
          };
        }
      } catch { /* fallback to canvas below */ }
    }
    return _extractImageViaCanvas(img);
  }

  function _waitFor(fn, timeoutMs = 15000, intervalMs = 100) {
    try {
      const immediate = fn();
      if (immediate) return Promise.resolve(immediate);
    } catch (err) {
      return Promise.reject(err);
    }

    return new Promise((resolve, reject) => {
      let settled = false;
      let observer = null;
      let pollTimer = null;
      let deadlineTimer = null;

      const cleanup = () => {
        if (observer) { try { observer.disconnect(); } catch {} observer = null; }
        if (pollTimer != null) clearInterval(pollTimer);
        if (deadlineTimer != null) clearTimeout(deadlineTimer);
      };

      const check = () => {
        if (settled) return;
        try {
          const val = fn();
          if (val) {
            settled = true;
            cleanup();
            resolve(val);
          }
        } catch (err) {
          settled = true;
          cleanup();
          reject(err);
        }
      };

      const observeRoot = document.body || document.documentElement;
      if (typeof MutationObserver === 'function' && observeRoot) {
        try {
          observer = new MutationObserver(() => check());
          observer.observe(observeRoot, { childList: true, subtree: true, attributes: true, characterData: true });
        } catch { observer = null; }
      }
      pollTimer = setInterval(check, Math.max(25, intervalMs));
      deadlineTimer = setTimeout(() => {
        if (settled) return;
        settled = true;
        cleanup();
        resolve(null);
      }, timeoutMs);
    });
  }

  async function handleProbeMuse(params = {}) {
    let sessionInfo = null;
    let authenticated = null;
    if (params.fetchSession) {
      try {
        const resp = await fetch('/api/session', { credentials: 'include' });
        if (resp.ok) {
          sessionInfo = await resp.json();
          authenticated = Boolean(
            sessionInfo?.authenticated ||
            sessionInfo?.user ||
            sessionInfo?.vm_id ||
            sessionInfo?.status === 'assigned',
          );
        } else if (resp.status === 401 || resp.status === 403) {
          authenticated = false;
        }
      } catch {}
    }

    const inputEl = _findInputBox();
    const out = {
      ok: true,
      runnerVersion: RUNNER_VERSION,
      pathname: location.pathname,
      href: location.href,
      composerReady: Boolean(inputEl),
      authenticated,
      sessionInfo,
      userHint: sessionInfo?.email || sessionInfo?.user?.email || null,
      userAgent: navigator.userAgent,
      blobCount: blobRegistry.size,
    };
    if (params.includeStorage) {
      out.localStorage = _readStorageSnapshot(window.localStorage);
      out.sessionStorage = _readStorageSnapshot(window.sessionStorage);
    }
    return out;
  }

  async function handleApiFetch(params = {}) {
    const { url, method = 'GET', headers = {}, body = null } = params;
    if (!url) return { error: 'MISSING_URL' };
    const init = {
      method: String(method).toUpperCase(),
      credentials: 'include',
      headers: { ...headers },
    };
    if (body !== null && body !== undefined && init.method !== 'GET' && init.method !== 'HEAD') {
      if (typeof body === 'string') {
        init.body = body;
      } else {
        init.body = JSON.stringify(body);
        if (!Object.keys(init.headers).some((k) => k.toLowerCase() === 'content-type')) {
          init.headers['Content-Type'] = 'application/json';
        }
      }
    }
    const resp = await fetch(url, init);
    const text = await resp.text();
    let parsed = null;
    try { parsed = JSON.parse(text); } catch {}
    return {
      status: resp.status,
      ok: resp.ok,
      json: parsed,
      text: parsed ? null : text.slice(0, 16000),
    };
  }

  async function handleProbeUi() {
    const buttons = Array.from(document.querySelectorAll('button, a'))
      .filter(_isVisible)
      .slice(0, 80)
      .map((el) => ({
        tag: el.tagName.toLowerCase(),
        text: (el.innerText || '').trim().slice(0, 60),
        aria: el.getAttribute('aria-label'),
        testId: el.getAttribute('data-testid'),
        href: el.getAttribute('href'),
      }));
    const textareas = Array.from(document.querySelectorAll('textarea, [role="textbox"]'))
      .map((el) => ({
        tag: el.tagName.toLowerCase(),
        aria: el.getAttribute('aria-label'),
        placeholder: el.getAttribute('placeholder'),
        visible: _isVisible(el),
      }));
    return {
      ok: true,
      runnerVersion: RUNNER_VERSION,
      pathname: location.pathname,
      buttons,
      textareas,
    };
  }

  async function handleScanImages() {
    const imgs = Array.from(document.querySelectorAll('img'));
    const seen = new Set();
    const results = [];
    for (const img of imgs) {
      const src = img.currentSrc || img.src || '';
      if (!src || seen.has(src)) continue;
      if (!src.startsWith('blob:') && !src.includes('metaaivm.com') && !src.includes('muse.ai')) continue;
      const w = img.naturalWidth || img.width || 0;
      const h = img.naturalHeight || img.height || 0;
      if (w > 0 && w < 128 && h > 0 && h < 128) continue;
      seen.add(src);
      results.push({
        src,
        alt: img.alt || '',
        width: w,
        height: h,
        inBlobRegistry: blobRegistry.has(src),
      });
    }
    return { ok: true, count: results.length, images: results };
  }

  async function handleFetchMedia(params = {}) {
    const { url } = params;
    if (!url || (!url.startsWith('https://') && !url.startsWith('blob:'))) {
      return { error: 'INVALID_MEDIA_URL' };
    }
    if (url.startsWith('blob:')) {
      const blob = blobRegistry.get(url);
      if (blob) {
        const base64 = await _blobToBase64(blob);
        return {
          status: 200,
          mimeType: blob.type || 'image/webp',
          size: blob.size,
          base64,
          fromBlobRegistry: true,
        };
      }
      const img = Array.from(document.querySelectorAll('img')).find(
        (el) => (el.currentSrc || el.src) === url && el.complete && el.naturalWidth > 0,
      );
      if (img) {
        const ext = await _extractImageBinary(img);
        if (ext) {
          return {
            status: 200,
            mimeType: ext.mimeType,
            size: Math.floor(ext.base64.length * 0.75),
            base64: ext.base64,
            extractedFromCanvas: Boolean(ext.extractedFromCanvas),
          };
        }
      }
      return { error: 'BLOB_IMG_NOT_FOUND_IN_DOM' };
    }

    const resp = await fetch(url, { credentials: 'include' });
    if (!resp.ok) return { status: resp.status, error: `MEDIA_HTTP_${resp.status}` };
    const blob = await resp.blob();
    const base64 = await _blobToBase64(blob);
    return {
      status: resp.status,
      mimeType: blob.type || resp.headers.get('content-type') || 'image/webp',
      size: blob.size,
      base64,
    };
  }

  async function _attachFiles(attachments) {
    if (!attachments?.length) return;
    const fileInput = document.querySelector('input[type="file"]');
    if (!fileInput) throw new Error('FILE_INPUT_NOT_FOUND');
    const dt = new DataTransfer();
    for (const att of attachments) {
      const bin = atob(att.base64);
      const bytes = new Uint8Array(bin.length);
      for (let i = 0; i < bin.length; i += 1) bytes[i] = bin.charCodeAt(i);
      const file = new File([bytes], att.filename || 'image.png', { type: att.mimeType || 'image/png' });
      dt.items.add(file);
    }
    fileInput.files = dt.files;
    fileInput.dispatchEvent(new Event('change', { bubbles: true }));
    await _sleep(800);
  }

  function _findButtonByTextOrAria(needles, root = document) {
    const wants = (needles || []).map((s) => s.toLowerCase());
    const els = Array.from(root.querySelectorAll('button, [role="button"], [role="menuitem"], a'));
    for (const w of wants) {
      const hit = els.find((el) => {
        if (!_isVisible(el)) return false;
        const aria = (el.getAttribute('aria-label') || '').toLowerCase();
        const txt = (el.innerText || '').trim().toLowerCase();
        return aria === w || txt === w || aria.includes(w) || txt.includes(w);
      });
      if (hit) return hit;
    }
    return null;
  }

  async function _ensureCleanChatIfRequested(params) {
    if (params.sessionId) {
      if (!location.pathname.includes(params.sessionId)) {
        // Navigate directly to /thread/<sessionId> if known
        const target = `/thread/${params.sessionId}`;
        if (location.pathname !== target) {
          history.pushState({}, '', target);
          window.dispatchEvent(new PopStateEvent('popstate'));
          await _sleep(800);
        }
      }
      return;
    }
    if (!params.newChat) return;

    // If already in an empty side chat (or empty main chat), no need to create another
    const existingLog = _findChatLog();
    const hasMessages = Boolean(existingLog && existingLog.children.length > 0);
    if (!hasMessages && _findInputBox()) return;

    // 1. Direct "New side chat" button if drawer is already open
    let newSideChatBtn = _findButtonByTextOrAria(['new side chat', 'new chat']);
    if (!newSideChatBtn) {
      // 2. Click "Chats" ("Open chat and side chats") to open the Side chats drawer
      const chatsBtn = _findButtonByTextOrAria(['open chat and side chats', 'chats']);
      if (chatsBtn) {
        chatsBtn.click();
        newSideChatBtn = await _waitFor(
          () => _findButtonByTextOrAria(['new side chat', 'new chat']),
          3000,
          80,
        );
      }
    }
    if (newSideChatBtn) {
      newSideChatBtn.click();
      await _waitFor(() => {
        const log = _findChatLog();
        return Boolean(_findInputBox() && (!log || log.children.length === 0));
      }, 4000, 80);
      await _sleep(300);
    }
  }

  async function _deleteCurrentSideChat(params = {}) {
    // 1. Ensure Side chats drawer is open
    let nav = document.querySelector('nav[aria-label="Side chats"], [aria-label="Side chats"]');
    if (!nav || !_isVisible(nav)) {
      const chatsBtn = _findButtonByTextOrAria(['open chat and side chats', 'chats']);
      if (chatsBtn) {
        chatsBtn.click();
        nav = await _waitFor(() => {
          const el = document.querySelector('nav[aria-label="Side chats"], [aria-label="Side chats"]');
          return el && _isVisible(el) ? el : null;
        }, 2500, 60);
      }
    }
    if (!nav) return { ok: false, reason: 'SIDE_CHATS_DRAWER_NOT_FOUND' };

    // 2. Find active/target thread row in Side chats (avoiding New side chat / Back to main chat / drawer header)
    const rows = Array.from(nav.querySelectorAll('a, button, [role="button"]')).filter((el) => {
      if (!_isVisible(el)) return false;
      const aria = (el.getAttribute('aria-label') || '').toLowerCase();
      const txt = (el.innerText || '').trim().toLowerCase();
      const testId = (el.getAttribute('data-testid') || '').toLowerCase();
      if (testId === 'hatch-side-chats-options') return false;
      if (aria.includes('side chat options') || aria.includes('more thread actions')) return false;
      if (txt === 'new side chat' || txt === 'back to main chat' || txt === 'side chats' || !txt) return false;
      return true;
    });

    const sid = params?.sessionId ? String(params.sessionId) : '';
    const targetRow =
      (sid && rows.find((r) => (r.getAttribute('href') || '').includes(sid))) ||
      rows.find((r) => r.getAttribute('aria-current') === 'page' || (r.className || '').includes('active')) ||
      rows[0];

    if (!targetRow) return { ok: false, reason: 'SIDE_CHAT_ROW_NOT_FOUND' };

    // 3. Hover/focus row to reveal button[aria-label="More thread actions"]
    for (const evName of ['pointerenter', 'pointerover', 'mouseenter', 'mouseover']) {
      try {
        targetRow.dispatchEvent(new MouseEvent(evName, { bubbles: true, cancelable: true }));
      } catch {}
    }
    try { targetRow.focus(); } catch {}

    const moreBtn = await _waitFor(() => {
      const candidates = Array.from(nav.querySelectorAll('button[aria-label="More thread actions"]'));
      return candidates.find(_isVisible) || null;
    }, 2000, 50);
    if (!moreBtn) return { ok: false, reason: 'MORE_THREAD_ACTIONS_NOT_FOUND' };

    moreBtn.click();
    const delItem = await _waitFor(() => {
      const menu = document.querySelector('[role="menu"][aria-label="More thread actions"], [role="menu"]');
      if (!menu) return null;
      return Array.from(menu.querySelectorAll('[role="menuitem"]')).find(
        (m) => _isVisible(m) && (m.innerText || '').trim().toLowerCase() === 'delete',
      ) || null;
    }, 2500, 50);
    if (!delItem) return { ok: false, reason: 'DELETE_MENU_ITEM_NOT_FOUND' };

    delItem.click();
    await _sleep(350);
    const dlg = document.querySelector('[role="dialog"], [role="alertdialog"]');
    if (dlg) {
      const confirmBtn = _findButtonByTextOrAria(['delete', 'confirm'], dlg);
      if (confirmBtn) {
        confirmBtn.click();
        await _sleep(400);
      }
    }
    return { ok: true };
  }

  function _pickBestDialogImage(dlg) {
    if (!dlg) return null;
    const imgs = Array.from(dlg.querySelectorAll('img')).filter((im) => {
      if (!_isVisible(im) || !im.complete || im.naturalWidth <= 0) return false;
      const src = im.currentSrc || im.src || '';
      return src.startsWith('blob:') || src.includes('metaaivm.com') || src.includes('muse.ai');
    });
    if (!imgs.length) return null;
    // Lightbox renders two <img> tags: blurred backdrop (alt="", ~498px) and actual full-res (alt!="", e.g. 1600px).
    const fullCandidates = imgs.filter((im) => (im.getAttribute('alt') || '').trim().length > 0);
    const pool = fullCandidates.length ? fullCandidates : imgs;
    pool.sort((a, b) => (b.naturalWidth * b.naturalHeight) - (a.naturalWidth * a.naturalHeight));
    const best = pool[0];
    // Wait until full-res fs.raw finishes loading if only the 498px thumbnail backdrop is present
    if (!fullCandidates.length && best.naturalWidth <= 512) return null;
    return best;
  }

  async function _captureFullResFromButtons(newImgButtons, preferLightboxRaw = true) {
    const captured = [];
    for (const btn of newImgButtons) {
      const thumbImg = btn.querySelector('img');
      if (preferLightboxRaw) {
        try {
          btn.click();
          const dialogImg = await _waitFor(() => {
            const dlg = document.querySelector('div[role="dialog"]');
            return _pickBestDialogImage(dlg);
          }, 18000, 100);
          if (dialogImg) {
            const bin = await _extractImageBinary(dialogImg);
            if (bin) {
              captured.push({ ...bin, quality: 'original' });
            }
          }
          // Close lightbox
          document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', code: 'Escape', bubbles: true }));
          const closeBtn = document.querySelector('div[role="dialog"] button[aria-label*="Close" i]');
          if (closeBtn) closeBtn.click();
          await _sleep(300);
          if (captured.length > 0) continue;
        } catch {
          document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', code: 'Escape', bubbles: true }));
        }
      }
      if (thumbImg) {
        const bin = await _extractImageBinary(thumbImg);
        if (bin) captured.push({ ...bin, quality: 'thumbnail' });
      }
    }
    return captured;
  }

  async function handleRunTurn(detail) {
    const { id, params } = detail || {};
    if (!id || !params?.prompt) {
      window.dispatchEvent(new CustomEvent('MUSE_STREAM_ERROR', { detail: { id, error: 'INVALID_RUN_TURN' } }));
      return;
    }

    const ctrl = new AbortController();
    activeStreams.set(id, ctrl);

    let seq = 0;
    let streamText = '';
    let remoteSessionId = params.sessionId || null;
    let assistantMessageId = null;
    let modelName = null;
    let streamCompleted = false;
    let streamError = null;
    const presentationImages = [];

    const onNoiseEvent = (evt) => {
      const type = evt.type || evt.event || '';
      if (evt.session_id && !remoteSessionId) remoteSessionId = evt.session_id;
      if (type === 'message.user' && evt.session_id) remoteSessionId = evt.session_id;
      if (type === 'delta.message_start') {
        if (evt.message_id) assistantMessageId = evt.message_id;
        if (evt.metadata?.model) modelName = evt.metadata.model;
      } else if (type === 'delta.text_append' && typeof evt.text === 'string') {
        streamText += evt.text;
        seq += 1;
        window.dispatchEvent(new CustomEvent('MUSE_STREAM_CHUNK', {
          detail: { id, seq, chunk: evt.text },
        }));
      } else if (type === 'delta.presentation' && evt.kind === 'image') {
        const imgs = evt.data?.images || [];
        for (const im of imgs) presentationImages.push(im);
      } else if (type === 'delta.message_done') {
        if (evt.status === 'failed' || evt.error) {
          streamError = evt.error || 'MUSE_MESSAGE_FAILED';
        }
      } else if (type === 'task.status') {
        if (evt.status === 'completed') streamCompleted = true;
        if (evt.status === 'failed' || evt.status === 'error') {
          streamError = evt.error || 'MUSE_TASK_FAILED';
        }
      }
    };

    noiseListeners.add(onNoiseEvent);
    try {
      await _ensureCleanChatIfRequested(params);

      const inputBox = await _waitFor(_findInputBox, 10000, 100);
      if (!inputBox) throw new Error('COMPOSER_INPUT_NOT_FOUND');

      if (params.attachments?.length) {
        await _attachFiles(params.attachments);
      }

      const beforeImgButtons = new Set(
        Array.from(document.querySelectorAll('button[aria-label^="Open generated image"]')),
      );
      const beforeMsgCount = (_findChatLog()?.children?.length) || 0;

      inputBox.focus();
      if (inputBox.tagName === 'TEXTAREA' || inputBox.tagName === 'INPUT') {
        _setNativeTextareaValue(inputBox, params.prompt);
      } else {
        inputBox.textContent = params.prompt;
        inputBox.dispatchEvent(new InputEvent('input', { bubbles: true, data: params.prompt, inputType: 'insertText' }));
      }
      await _sleep(250);

      const sendBtn = await _waitFor(_findSendButton, 8000, 100);
      if (!sendBtn) throw new Error('SEND_BUTTON_NOT_READY');
      sendBtn.click();

      // Confirm submission (either Stop button appears, chat log grows, or input clears)
      const submitted = await _waitFor(() => {
        if (_findStopButton()) return true;
        const log = _findChatLog();
        if (log && log.children.length > beforeMsgCount) return true;
        if (inputBox.value === '') return true;
        return false;
      }, 10000, 100);
      if (!submitted) throw new Error('PROMPT_SUBMIT_NOT_CONFIRMED');

      // Wait for generation/response completion
      const deadline = Date.now() + (params.createImage ? 150000 : 90000);
      let sawRunning = false;
      while (Date.now() < deadline) {
        if (ctrl.signal.aborted) throw new Error('STREAM_ABORTED');
        if (streamError) throw new Error(streamError);

        const stopBtn = _findStopButton();
        if (stopBtn) sawRunning = true;

        const currentButtons = Array.from(document.querySelectorAll('button[aria-label^="Open generated image"]'));
        const newButtons = currentButtons.filter((b) => !beforeImgButtons.has(b));
        const newImgsReady = !params.createImage || newButtons.some((b) => {
          const im = b.querySelector('img');
          return im && im.complete && im.naturalWidth >= 128 && (im.currentSrc || im.src || '').startsWith('blob:');
        });

        if (streamCompleted && (!params.createImage || newImgsReady)) {
          await _sleep(400);
          break;
        }
        if (sawRunning && !stopBtn && (!params.createImage || newImgsReady)) {
          await _sleep(600);
          break;
        }
        await _sleep(250);
      }

      if (streamError) throw new Error(streamError);

      const finalButtons = Array.from(document.querySelectorAll('button[aria-label^="Open generated image"]'))
        .filter((b) => !beforeImgButtons.has(b));

      const preferLightboxRaw = params.preferLightboxRaw !== false;
      const images = await _captureFullResFromButtons(finalButtons, preferLightboxRaw);

      window.dispatchEvent(new CustomEvent('MUSE_STREAM_DONE', {
        detail: {
          id,
          status: 200,
          totalChunks: seq,
          data: {
            sessionId: remoteSessionId,
            messageId: assistantMessageId,
            model: modelName || 'Muse Spark',
            text: streamText.trim(),
            presentationImages,
            images,
          },
        },
      }));
    } catch (err) {
      window.dispatchEvent(new CustomEvent('MUSE_STREAM_ERROR', {
        detail: { id, status: 502, error: err?.message || 'RUN_TURN_FAILED' },
      }));
    } finally {
      noiseListeners.delete(onNoiseEvent);
      activeStreams.delete(id);
    }
  }

  window.addEventListener('MUSE_PAGE_CMD', async (e) => {
    const { requestId, action, params } = e.detail || {};
    if (!requestId) return;
    try {
      let result;
      if (action === 'probe_muse') result = await handleProbeMuse(params);
      else if (action === 'api_fetch') result = await handleApiFetch(params);
      else if (action === 'probe_ui') result = await handleProbeUi();
      else if (action === 'scan_images') result = await handleScanImages();
      else if (action === 'fetch_media') result = await handleFetchMedia(params);
      else if (action === 'delete_side_chat') result = await _deleteCurrentSideChat(params);
      else result = { error: `UNKNOWN_ACTION: ${action}` };

      window.dispatchEvent(new CustomEvent('MUSE_PAGE_RES', {
        detail: { requestId, result },
      }));
    } catch (err) {
      window.dispatchEvent(new CustomEvent('MUSE_PAGE_RES', {
        detail: { requestId, result: { error: err?.message || 'PAGE_RUNNER_ERROR' } },
      }));
    }
  }, { signal: _runnerListenerAbort.signal });

  window.addEventListener('MUSE_RUN_TURN_START', (e) => {
    void handleRunTurn(e.detail);
  }, { signal: _runnerListenerAbort.signal });

  window.addEventListener('MUSE_STREAM_ABORT', (e) => {
    const id = e.detail?.id;
    const ctrl = id ? activeStreams.get(id) : null;
    if (ctrl) ctrl.abort();
  }, { signal: _runnerListenerAbort.signal });

  window.__museKitTestHelpers = { _pickBestDialogImage };
})();
