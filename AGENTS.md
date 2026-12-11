# Muse Kit Workspace Guidelines

## Chrome Extension Versioning (`extension/manifest.json`)

- **Always bump the extension version** in `extension/manifest.json` whenever any file under `extension/` is modified:
  - Increment the numeric `"version"` (e.g., `"0.1.1"` → `"0.1.2"`). Chrome MV3 requires dot-separated integers **without leading zeros** in `"version"`.
  - Increment the display `"version_name"` using 3-digit zero-padding starting from `"0.1.001"` (e.g., `"0.1.001"` → `"0.1.002"`). Chrome shows `version_name` in `chrome://extensions`, and `extension/background.js` reports `version_name || version` to the popup, side panel, and server `/api/profiles`.
- **Auto-reload extension after bumping version:** call `POST http://127.0.0.1:8773/api/ext/reload` (which invokes `chrome.runtime.reload()` inside `background.js` and re-injects updated scripts into open `muse.ai` tabs).
- After updating `extension/`, run:
  ```bash
  node --check extension/background.js && node --check extension/content.js && node --check extension/page_runner.js && node --check extension/popup.js && node --check extension/side_panel.js && node tests/test_extension_mv3.cjs && node tests/test_page_runner.cjs
  ```
