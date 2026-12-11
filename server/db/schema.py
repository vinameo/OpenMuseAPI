"""SQLite schema and async connection helpers (WAL mode) for Muse Kit."""
import asyncio
import logging
import aiosqlite

from server.config import DB_PATH

logger = logging.getLogger(__name__)

_db_connection: aiosqlite.Connection | None = None
_db_lock = asyncio.Lock()

SCHEMA = """
CREATE TABLE IF NOT EXISTS account_profile (
    id              TEXT PRIMARY KEY,
    label           TEXT,
    account_index   INTEGER NOT NULL DEFAULT 0,
    tier            TEXT DEFAULT 'FREE',
    status          TEXT NOT NULL DEFAULT 'ONLINE' CHECK(status IN ('ONLINE','OFFLINE','COOLDOWN')),
    cooldown_until  TEXT,
    last_seen_at    TEXT,
    created_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
);

CREATE TABLE IF NOT EXISTS thread (
    id                  TEXT PRIMARY KEY,
    profile_id          TEXT REFERENCES account_profile(id) ON DELETE SET NULL,
    mode                TEXT NOT NULL DEFAULT 'ephemeral' CHECK(mode IN ('ephemeral','persistent')),
    title               TEXT,
    model               TEXT NOT NULL DEFAULT 'muse-default',
    aspect_ratio        TEXT NOT NULL DEFAULT '16:9',
    muse_conversation_id TEXT,
    muse_session_id     TEXT,
    last_message_id     TEXT,
    status              TEXT NOT NULL DEFAULT 'ACTIVE' CHECK(status IN ('ACTIVE','ARCHIVED','DELETED')),
    created_at          TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
    updated_at          TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
);

CREATE TABLE IF NOT EXISTS message (
    id              TEXT PRIMARY KEY,
    thread_id       TEXT NOT NULL REFERENCES thread(id) ON DELETE CASCADE,
    role            TEXT NOT NULL CHECK(role IN ('user','assistant','system')),
    content         TEXT,
    thoughts        TEXT,
    model           TEXT,
    attachments     TEXT,
    raw_metadata    TEXT,
    created_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
);

CREATE TABLE IF NOT EXISTS asset (
    id              TEXT PRIMARY KEY,
    thread_id       TEXT REFERENCES thread(id) ON DELETE SET NULL,
    message_id      TEXT REFERENCES message(id) ON DELETE SET NULL,
    kind            TEXT NOT NULL CHECK(kind IN ('input_file','generated_image')),
    mime_type       TEXT,
    local_path      TEXT,
    remote_url      TEXT,
    remote_file_ref TEXT,
    sha256          TEXT,
    created_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
);

CREATE TABLE IF NOT EXISTS job (
    id              TEXT PRIMARY KEY,
    batch_id        TEXT,
    thread_id       TEXT REFERENCES thread(id) ON DELETE SET NULL,
    profile_id      TEXT REFERENCES account_profile(id) ON DELETE SET NULL,
    type            TEXT NOT NULL CHECK(type IN ('CHAT','GENERATE_IMAGE','EDIT_IMAGE','DELETE_REMOTE_THREAD')),
    model           TEXT DEFAULT 'muse-default',
    aspect_ratio    TEXT DEFAULT '16:9',
    payload_json    TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'PENDING' CHECK(status IN ('PENDING','PROCESSING','COMPLETED','FAILED','CANCELLED')),
    result_json     TEXT,
    error_message   TEXT,
    retry_count     INTEGER NOT NULL DEFAULT 0,
    next_retry_at   TEXT,
    priority        INTEGER NOT NULL DEFAULT 10,
    created_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
    updated_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
);

CREATE INDEX IF NOT EXISTS idx_thread_profile ON thread(profile_id);
CREATE INDEX IF NOT EXISTS idx_message_thread ON message(thread_id);
CREATE INDEX IF NOT EXISTS idx_job_status_priority ON job(status, priority, created_at);
CREATE INDEX IF NOT EXISTS idx_job_batch ON job(batch_id);
"""


async def get_db() -> aiosqlite.Connection:
    """Return the shared async SQLite connection."""
    global _db_connection
    if _db_connection is None:
        async with _db_lock:
            if _db_connection is None:
                DB_PATH.parent.mkdir(parents=True, exist_ok=True)
                conn = await aiosqlite.connect(str(DB_PATH))
                conn.row_factory = aiosqlite.Row
                await conn.execute("PRAGMA journal_mode=WAL")
                await conn.execute("PRAGMA foreign_keys=ON")
                _db_connection = conn
    return _db_connection


async def init_db() -> None:
    """Initialize SQLite schema and apply safe additive migrations."""
    db = await get_db()
    await db.executescript(SCHEMA)
    cur = await db.execute("PRAGMA table_info(job)")
    job_cols = {row["name"] for row in await cur.fetchall()}
    if "idempotency_key" not in job_cols:
        await db.execute("ALTER TABLE job ADD COLUMN idempotency_key TEXT")
    await db.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_job_idempotency "
        "ON job(idempotency_key) WHERE idempotency_key IS NOT NULL"
    )
    await db.execute(
        "CREATE INDEX IF NOT EXISTS idx_job_next_retry ON job(status, next_retry_at)"
    )

    cur_p = await db.execute("PRAGMA table_info(account_profile)")
    prof_cols = {row["name"] for row in await cur_p.fetchall()}
    if "user_hint" not in prof_cols:
        await db.execute("ALTER TABLE account_profile ADD COLUMN user_hint TEXT")
    if "session_json" not in prof_cols:
        await db.execute("ALTER TABLE account_profile ADD COLUMN session_json TEXT")

    await db.commit()
    logger.info("Initialized SQLite DB at %s", DB_PATH)


async def close_db() -> None:
    """Close shared SQLite connection on shutdown."""
    global _db_connection
    async with _db_lock:
        if _db_connection is not None:
            await _db_connection.close()
            _db_connection = None
            logger.info("Closed SQLite DB")
