# Muse Kit

Local browser-bridge & session-synced HTTP gateway (`MUSE_PORT=8773`) + Chrome MV3 Extension (`EX_MUSE_PORT=9773`) for `muse.ai`.

## Quick Start

```bash
cd /Users/vinameo/Dev/FitXinh/ai-media-kit/muse-kit
./setup.sh
MUSE_PORT=8773 EX_MUSE_PORT=9773 .venv/bin/python -m server.main
```

Load `extension/` in `chrome://extensions` (Developer Mode -> Load unpacked) while signed into `https://muse.ai/`.

## Tests

```bash
.venv/bin/python -m pytest tests -v
node tests/test_extension_mv3.cjs
node tests/test_page_runner.cjs
```

See [docs/AGENT_API_GUIDE.md](docs/AGENT_API_GUIDE.md) for all REST, Batch Queue, Session Sync, and OpenAI-compatible endpoints.
