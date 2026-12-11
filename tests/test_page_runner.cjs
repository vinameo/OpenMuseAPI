const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const source = fs.readFileSync(
  path.join(__dirname, '..', 'extension', 'page_runner.js'),
  'utf8',
);

// Minimal fake DOM test verifying lightbox image selection picks full-res alt!="" over 498px backdrop
class FakeEl {
  constructor(tag, attrs = {}, text = '') {
    this.tagName = tag.toUpperCase();
    this.attrs = { ...attrs };
    this.innerText = text;
    this.textContent = text;
    this.children = [];
    this.parentElement = null;
    this.complete = Boolean(attrs.complete);
    this.naturalWidth = attrs.naturalWidth || 0;
    this.naturalHeight = attrs.naturalHeight || 0;
    this.src = attrs.src || '';
    this.currentSrc = attrs.src || '';
  }
  append(...nodes) {
    for (const n of nodes) {
      n.parentElement = this;
      this.children.push(n);
    }
    return this;
  }
  getAttribute(k) {
    return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null;
  }
  getBoundingClientRect() {
    return { left: 0, top: 0, width: 100, height: 100 };
  }
  querySelectorAll(sel) {
    const out = [];
    const walk = (n) => {
      for (const ch of n.children) {
        if (sel === 'img' && ch.tagName === 'IMG') out.push(ch);
        walk(ch);
      }
    };
    walk(this);
    return out;
  }
}

const listeners = new Map();
const windowObj = {
  location: { pathname: '/', href: 'https://muse.ai/' },
  localStorage: { length: 0, key: () => null, getItem: () => null },
  sessionStorage: { length: 0, key: () => null, getItem: () => null },
  navigator: { userAgent: 'TestUA' },
  addEventListener(type, fn) {
    if (!listeners.has(type)) listeners.set(type, []);
    listeners.get(type).push(fn);
  },
  dispatchEvent() { return true; },
};

const dlg = new FakeEl('div', { role: 'dialog' });
const backdropImg = new FakeEl('img', {
  alt: '',
  src: 'blob:https://muse.ai/backdrop-498',
  complete: true,
  naturalWidth: 498,
  naturalHeight: 498,
});
const fullResImg = new FakeEl('img', {
  alt: 'A simple red apple',
  src: 'blob:https://muse.ai/fullres-1600',
  complete: true,
  naturalWidth: 1600,
  naturalHeight: 1600,
});
dlg.append(backdropImg, fullResImg);

const context = vm.createContext({
  AbortController,
  CustomEvent: class { constructor(t, o) { this.type = t; this.detail = o?.detail; } },
  Event: class { constructor(t) { this.type = t; } },
  InputEvent: class { constructor(t) { this.type = t; } },
  KeyboardEvent: class { constructor(t) { this.type = t; } },
  TextDecoder,
  URL,
  Blob,
  window: windowObj,
  document: {
    querySelectorAll: () => [],
    querySelector: () => null,
    dispatchEvent: () => true,
  },
  getComputedStyle: () => ({ display: 'block', visibility: 'visible' }),
  fetch: async () => ({ ok: true, status: 200, json: async () => ({}), text: async () => '{}' }),
  XMLHttpRequest: function () {},
  setTimeout,
  clearTimeout,
  setInterval,
  clearInterval,
});
context.XMLHttpRequest.prototype = { open() {}, setRequestHeader() {}, send() {} };

vm.runInContext(source, context, { filename: 'page_runner.js' });

const chosen = windowObj.__museKitTestHelpers._pickBestDialogImage(dlg);
assert.ok(chosen, 'Expected _pickBestDialogImage to choose an image');
assert.equal(chosen.src, 'blob:https://muse.ai/fullres-1600');
assert.equal(chosen.naturalWidth, 1600);

console.log('Muse Kit page_runner lightbox & hook test passed');
