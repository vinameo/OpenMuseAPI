"""Configuration constants for Muse Kit."""
import json
import os
from pathlib import Path

BASE_DIR = Path(os.environ.get("MUSE_KIT_DIR", Path(__file__).resolve().parent.parent))


def _load_dotenv(env_path: Path) -> None:
    """Load KEY=VALUE pairs from .env into os.environ without overriding existing vars."""
    if not env_path.is_file():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export "):].strip()
        key, _, val = line.partition("=")
        key = key.strip()
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ('"', "'"):
            val = val[1:-1]
        if key:
            os.environ.setdefault(key, val)


_load_dotenv(BASE_DIR / ".env")

DB_PATH = Path(os.environ.get("MUSE_KIT_DB_PATH", str(BASE_DIR / "muse_kit.db")))

# ─── Server Ports ─────────────────────────────────────────────
API_HOST = os.environ.get("MUSE_HOST", os.environ.get("API_HOST", "127.0.0.1"))
API_PORT = int(os.environ.get("MUSE_PORT", os.environ.get("API_PORT", "8773")))
WS_HOST = os.environ.get("EX_MUSE_HOST", os.environ.get("WS_HOST", "127.0.0.1"))
WS_PORT = int(os.environ.get("EX_MUSE_PORT", os.environ.get("WS_PORT", "9773")))

# Optional local API bearer token for /v1/* and /api/* (empty = disabled)
MUSE_KIT_API_KEY = os.environ.get("MUSE_KIT_API_KEY", "").strip()

# ─── Default Generation Settings (all overridable per-request) ─
DEFAULT_MODEL = os.environ.get("MUSE_DEFAULT_MODEL", "muse-default")
DEFAULT_IMAGE_ASPECT_RATIO = os.environ.get("MUSE_DEFAULT_IMAGE_ASPECT_RATIO", "16:9")
DEFAULT_IMAGE_QUALITY = os.environ.get("MUSE_DEFAULT_IMAGE_QUALITY", "original").strip().lower() or "original"
DEFAULT_CREATE_IMAGE_TOOL = os.environ.get("MUSE_DEFAULT_CREATE_IMAGE_TOOL", "1") == "1"
DEFAULT_THREAD_MODE = os.environ.get("MUSE_DEFAULT_THREAD_MODE", "ephemeral")
AUTO_DELETE_EPHEMERAL = os.environ.get("MUSE_AUTO_DELETE_EPHEMERAL", "1") == "1"

# ─── Direct Noise Protocol & Keepalive ────────────────────────
USE_NOISE_DIRECT = os.environ.get("MUSE_USE_NOISE", "1") == "1"
NOISE_FALLBACK_TO_CHROME = os.environ.get("MUSE_NOISE_FALLBACK", "1") == "1"
VM_WAKE_CONFIRM_S = max(0.0, float(os.environ.get("MUSE_VM_WAKE_CONFIRM_S", "20.0")))
VM_WAKE_POLL_S = max(0.5, float(os.environ.get("MUSE_VM_WAKE_POLL_S", "2.0")))
SSE_HEARTBEAT_INTERVAL_S = max(0.0, float(os.environ.get("MUSE_SSE_HEARTBEAT_S", "10.0")))
SESSION_KEEPALIVE_INTERVAL_S = max(0.0, float(os.environ.get("MUSE_KEEPALIVE_INTERVAL_S", "600.0")))

# ─── Rate Guard & Concurrency ─────────────────────────────────
CHAT_MAX_CONCURRENT = max(1, int(os.environ.get("MUSE_CHAT_MAX_CONCURRENT", "2")))
CHAT_MIN_INTERVAL_S = max(0.0, float(os.environ.get("MUSE_CHAT_MIN_INTERVAL_S", "1.0")))
IMAGE_MAX_CONCURRENT = max(1, int(os.environ.get("MUSE_IMAGE_MAX_CONCURRENT", "1")))
IMAGE_MIN_INTERVAL_S = max(0.0, float(os.environ.get("MUSE_IMAGE_MIN_INTERVAL_S", "2.0")))
UNUSUAL_ACTIVITY_COOLDOWN_S = max(
    0.0, float(os.environ.get("MUSE_UNUSUAL_ACTIVITY_COOLDOWN_S", "120"))
)
QUOTA_COOLDOWN_S = max(
    60.0, float(os.environ.get("MUSE_QUOTA_COOLDOWN_S", "1800"))
)

# ─── Background Job Queue ─────────────────────────────────────
QUEUE_POLL_INTERVAL_S = max(0.1, float(os.environ.get("MUSE_QUEUE_POLL_INTERVAL_S", "0.5")))
QUEUE_MAX_CONCURRENT = max(1, int(os.environ.get("MUSE_QUEUE_MAX_CONCURRENT", "4")))
QUEUE_MAX_RETRIES = max(0, int(os.environ.get("MUSE_QUEUE_MAX_RETRIES", "3")))
QUEUE_RETRY_BASE_DELAY_S = max(0.5, float(os.environ.get("MUSE_QUEUE_RETRY_BASE_DELAY_S", "5.0")))

# ─── Attachment Limits ────────────────────────────────────────
MAX_ATTACHMENT_FILES = max(1, int(os.environ.get("MUSE_MAX_ATTACHMENT_FILES", "5")))
MAX_ATTACHMENT_TOTAL_BYTES = max(
    1024, int(os.environ.get("MUSE_MAX_ATTACHMENT_TOTAL_BYTES", str(10 * 1024 * 1024)))
)

# ─── Directories & Capture ────────────────────────────────────
OUTPUT_DIR = BASE_DIR / "output"
ASSETS_DIR = OUTPUT_DIR / "assets"
CAPTURE_DIR = BASE_DIR / "scratch" / "captures"
MUSE_CAPTURE_MODE = os.environ.get("MUSE_CAPTURE_MODE", "0") == "1"

# ─── Models & Registry ────────────────────────────────────────
_MODELS_FILE = Path(__file__).parent / "models.json"
with open(_MODELS_FILE, encoding="utf-8") as _f:
    MODELS_CONFIG = json.load(_f)
