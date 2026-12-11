# Muse Kit — API Guide for AI Agents (Image Generation & Chat)

Local **Muse Kit** HTTP gateway (`http://127.0.0.1:8773`) + Chrome MV3 Extension WebSocket (`ws://127.0.0.1:9773`) for `muse.ai`.

---

## 1. Base URL, Ports & Pre-flight

- **HTTP API Base URL (`MUSE_PORT`):** `http://127.0.0.1:8773`
- **Extension WebSocket Port (`EX_MUSE_PORT`):** `ws://127.0.0.1:9773`
- **Authentication:** Optional `MUSE_KIT_API_KEY` (`Authorization: Bearer <key>`).

### Pre-flight
1. `GET /health` — check `extension_connected == true`, `api_port == 8773`, `ws_port == 9773`.
2. `GET /api/profiles` — inspect connected Chrome profiles, `authenticated`, `has_session_cookie`, `cookie_names`, `local_storage_keys`, `session_storage_keys`.
3. `GET /api/ext/session-context` — inspect synced browser cookies, `localStorage`, `sessionStorage`, and `/api/session` info.
4. `POST /api/ext/sync-session` — force refresh of cookies (`hatch_sess`), `localStorage`, `sessionStorage`, and `/api/session`.
5. `GET /api/ext/muse-session` / `POST /api/ext/wake-vm` — direct Python HTTPS calls to Muse APIs using Extension-synced cookies.

---

## 2. Image Generation & Download

### `POST /api/image/generate`
Supports `application/json` and `multipart/form-data`:
```json
{
  "prompt": "A cozy snowy mountain cabin at dusk, warm golden lights",
  "aspect_ratio": "16:9",
  "image_quality": "original",
  "thread_mode": "ephemeral"
}
```
- `image_quality`: `"original"` (default — clicks image lightbox in `muse.ai` to trigger `fs.raw` and extracts full-resolution WebP/PNG bytes) or `"thumbnail"` (`fs.thumbnail` inline preview).
- `thread_mode`: `"ephemeral"` (default — opens a clean side chat, saves images locally under `output/assets/`, then deletes the side chat) or `"persistent"` (keeps `thread_id` for `/api/image/edit`).

### Download & Cleanup Lifecycle
1. Read `asset["local_url"]` (`/api/assets/{asset_id}`) from `response["assets"]`.
2. Download binary image via `GET http://127.0.0.1:8773/api/assets/{asset_id}`.
3. Clean up staging file via `DELETE http://127.0.0.1:8773/api/assets/{asset_id}` (or `POST /api/assets/delete-batch`).

---

## 3. Batch Queue & OpenAI-Compatible API

- `POST /api/jobs` / `POST /api/jobs/batch` — enqueue batch prompts (`GENERATE_IMAGE`, `EDIT_IMAGE`, `CHAT`)
- `GET /api/jobs/batch-status?batch_id=...` — poll batch progress
- `POST /v1/chat/completions` — OpenAI-compatible Chat Completions (supports `create_image: true`, `aspect_ratio`, `return_image_base64`)
