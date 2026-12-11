"""Async SQLite CRUD helpers for Muse Kit."""
from __future__ import annotations

import json
import uuid
from typing import Any, Optional

from server.db.schema import get_db


def _row_to_dict(row: Any) -> Optional[dict[str, Any]]:
    return dict(row) if row is not None else None


# ── Account Profiles ──────────────────────────────────────────────────────────

async def upsert_profile(
    profile_id: str,
    *,
    label: str = "default",
    account_index: int = 0,
    status: str = "ONLINE",
) -> None:
    db = await get_db()
    await db.execute(
        """
        INSERT INTO account_profile (id, label, account_index, status, last_seen_at)
        VALUES (?, ?, ?, ?, strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
        ON CONFLICT(id) DO UPDATE SET
            label = excluded.label,
            account_index = excluded.account_index,
            status = excluded.status,
            last_seen_at = excluded.last_seen_at
        """,
        (profile_id, label, account_index, status),
    )
    await db.commit()


async def save_profile_session(
    profile_id: str,
    *,
    label: str = "default",
    user_hint: Optional[str] = None,
    session_data: dict[str, Any],
) -> None:
    """Persist synced cookies, user_agent, and session metadata so Noise runs without Chrome open."""
    db = await get_db()
    payload = json.dumps(session_data, ensure_ascii=False)
    await db.execute(
        """
        INSERT INTO account_profile (id, label, status, user_hint, session_json, last_seen_at)
        VALUES (?, ?, 'ONLINE', ?, ?, strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
        ON CONFLICT(id) DO UPDATE SET
            label = excluded.label,
            status = 'ONLINE',
            user_hint = COALESCE(excluded.user_hint, account_profile.user_hint),
            session_json = excluded.session_json,
            last_seen_at = excluded.last_seen_at
        """,
        (profile_id, label or "default", user_hint, payload),
    )
    await db.commit()


async def load_persisted_profile_sessions() -> list[dict[str, Any]]:
    """Load all persisted profile session snapshots from SQLite."""
    db = await get_db()
    cur = await db.execute(
        "SELECT id, label, user_hint, session_json FROM account_profile WHERE session_json IS NOT NULL"
    )
    rows = await cur.fetchall()
    out: list[dict[str, Any]] = []
    for row in rows:
        try:
            data = json.loads(row["session_json"])
            if isinstance(data, dict):
                out.append({
                    "profile_id": row["id"],
                    "label": row["label"] or "default",
                    "user_hint": row["user_hint"],
                    "session_data": data,
                })
        except json.JSONDecodeError:
            continue
    return out


# ── Threads ───────────────────────────────────────────────────────────────────

async def create_thread(
    *,
    profile_id: Optional[str],
    mode: str = "ephemeral",
    model: str = "muse-default",
    aspect_ratio: str = "16:9",
    title: Optional[str] = None,
    muse_conversation_id: Optional[str] = None,
    muse_session_id: Optional[str] = None,
) -> dict[str, Any]:
    tid = str(uuid.uuid4())
    db = await get_db()
    await db.execute(
        """
        INSERT INTO thread (
            id, profile_id, mode, title, model, aspect_ratio, muse_conversation_id, muse_session_id
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (tid, profile_id, mode, title, model, aspect_ratio, muse_conversation_id, muse_session_id),
    )
    await db.commit()
    return await get_thread(tid)  # type: ignore[return-value]


async def get_thread(thread_id: str) -> Optional[dict[str, Any]]:
    db = await get_db()
    cur = await db.execute("SELECT * FROM thread WHERE id = ?", (thread_id,))
    return _row_to_dict(await cur.fetchone())


async def list_threads(*, status: str = "ACTIVE", limit: int = 50) -> list[dict[str, Any]]:
    db = await get_db()
    cur = await db.execute(
        "SELECT * FROM thread WHERE status = ? ORDER BY updated_at DESC LIMIT ?",
        (status, limit),
    )
    return [dict(r) for r in await cur.fetchall()]


async def update_thread(thread_id: str, **fields: Any) -> Optional[dict[str, Any]]:
    if not fields:
        return await get_thread(thread_id)
    allowed = {
        "profile_id",
        "mode",
        "title",
        "model",
        "aspect_ratio",
        "muse_conversation_id",
        "muse_session_id",
        "last_message_id",
        "status",
    }
    updates = {k: v for k, v in fields.items() if k in allowed}
    if not updates:
        return await get_thread(thread_id)
    cols = ", ".join(f"{k} = ?" for k in updates)
    vals = list(updates.values()) + [thread_id]
    db = await get_db()
    await db.execute(
        f"UPDATE thread SET {cols}, updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now') WHERE id = ?",
        vals,
    )
    await db.commit()
    return await get_thread(thread_id)


# ── Messages ──────────────────────────────────────────────────────────────────

async def add_message(
    *,
    thread_id: str,
    role: str,
    content: Optional[str],
    thoughts: Optional[str] = None,
    model: Optional[str] = None,
    attachments: Optional[list[str]] = None,
    raw_metadata: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    mid = str(uuid.uuid4())
    db = await get_db()
    await db.execute(
        """
        INSERT INTO message (id, thread_id, role, content, thoughts, model, attachments, raw_metadata)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            mid,
            thread_id,
            role,
            content,
            thoughts,
            model,
            json.dumps(attachments) if attachments is not None else None,
            json.dumps(raw_metadata, ensure_ascii=False) if raw_metadata is not None else None,
        ),
    )
    await db.commit()
    cur = await db.execute("SELECT * FROM message WHERE id = ?", (mid,))
    return dict(await cur.fetchone())  # type: ignore[arg-type]


async def list_messages(thread_id: str) -> list[dict[str, Any]]:
    db = await get_db()
    cur = await db.execute(
        "SELECT * FROM message WHERE thread_id = ? ORDER BY created_at ASC",
        (thread_id,),
    )
    return [dict(r) for r in await cur.fetchall()]


# ── Assets ────────────────────────────────────────────────────────────────────

async def create_asset(
    *,
    kind: str,
    mime_type: Optional[str],
    local_path: str,
    sha256: str,
    thread_id: Optional[str] = None,
    message_id: Optional[str] = None,
    remote_url: Optional[str] = None,
    remote_file_ref: Optional[str] = None,
) -> dict[str, Any]:
    aid = str(uuid.uuid4())
    db = await get_db()
    await db.execute(
        """
        INSERT INTO asset (id, thread_id, message_id, kind, mime_type, local_path, remote_url, remote_file_ref, sha256)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (aid, thread_id, message_id, kind, mime_type, local_path, remote_url, remote_file_ref, sha256),
    )
    await db.commit()
    return await get_asset(aid)  # type: ignore[return-value]


async def get_asset(asset_id: str) -> Optional[dict[str, Any]]:
    db = await get_db()
    cur = await db.execute("SELECT * FROM asset WHERE id = ?", (asset_id,))
    return _row_to_dict(await cur.fetchone())


async def list_assets(*, limit: int = 100) -> list[dict[str, Any]]:
    db = await get_db()
    cur = await db.execute(
        "SELECT * FROM asset ORDER BY created_at DESC LIMIT ?",
        (limit,),
    )
    return [dict(r) for r in await cur.fetchall()]


async def list_assets_for_message(
    message_id: str,
    *,
    kind: Optional[str] = None,
) -> list[dict[str, Any]]:
    db = await get_db()
    if kind:
        cur = await db.execute(
            "SELECT * FROM asset WHERE message_id = ? AND kind = ? ORDER BY created_at ASC, rowid ASC",
            (message_id, kind),
        )
    else:
        cur = await db.execute(
            "SELECT * FROM asset WHERE message_id = ? ORDER BY created_at ASC, rowid ASC",
            (message_id,),
        )
    return [dict(r) for r in await cur.fetchall()]


async def list_assets_for_thread(
    thread_id: str,
    *,
    kind: Optional[str] = None,
) -> list[dict[str, Any]]:
    db = await get_db()
    if kind:
        cur = await db.execute(
            "SELECT * FROM asset WHERE thread_id = ? AND kind = ? ORDER BY created_at ASC, rowid ASC",
            (thread_id, kind),
        )
    else:
        cur = await db.execute(
            "SELECT * FROM asset WHERE thread_id = ? ORDER BY created_at ASC, rowid ASC",
            (thread_id,),
        )
    return [dict(r) for r in await cur.fetchall()]


async def delete_asset(asset_id: str) -> bool:
    db = await get_db()
    cur = await db.execute("DELETE FROM asset WHERE id = ?", (asset_id,))
    await db.commit()
    return cur.rowcount > 0


# ── Jobs (Queue & Batch) ─────────────────────────────────────────────────────

async def create_job(
    *,
    job_type: str,
    payload: dict[str, Any],
    batch_id: Optional[str] = None,
    thread_id: Optional[str] = None,
    profile_id: Optional[str] = None,
    model: str = "muse-default",
    aspect_ratio: str = "16:9",
    priority: int = 10,
    idempotency_key: Optional[str] = None,
) -> tuple[dict[str, Any], bool]:
    """Insert a new PENDING job, or return the existing job if idempotency_key matches."""
    db = await get_db()
    if idempotency_key:
        existing = await get_job_by_idempotency_key(idempotency_key)
        if existing is not None:
            return existing, False

    jid = str(uuid.uuid4())
    payload_str = json.dumps(payload, ensure_ascii=False)
    try:
        await db.execute(
            """
            INSERT INTO job (
                id, batch_id, thread_id, profile_id, type, model,
                aspect_ratio, payload_json, status, priority, idempotency_key
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', ?, ?)
            """,
            (
                jid,
                batch_id,
                thread_id,
                profile_id,
                job_type,
                model,
                aspect_ratio,
                payload_str,
                priority,
                idempotency_key,
            ),
        )
        await db.commit()
    except Exception:
        if idempotency_key:
            existing = await get_job_by_idempotency_key(idempotency_key)
            if existing is not None:
                return existing, False
        raise
    return await get_job(jid), True  # type: ignore[return-value]


async def get_job(job_id: str) -> Optional[dict[str, Any]]:
    db = await get_db()
    cur = await db.execute("SELECT * FROM job WHERE id = ?", (job_id,))
    return _row_to_dict(await cur.fetchone())


async def get_job_by_idempotency_key(idempotency_key: str) -> Optional[dict[str, Any]]:
    db = await get_db()
    cur = await db.execute("SELECT * FROM job WHERE idempotency_key = ?", (idempotency_key,))
    return _row_to_dict(await cur.fetchone())


async def list_jobs(
    *,
    status: Optional[str] = None,
    batch_id: Optional[str] = None,
    job_type: Optional[str] = None,
    limit: int = 100,
) -> list[dict[str, Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if status:
        clauses.append("status = ?")
        params.append(status)
    if batch_id:
        clauses.append("batch_id = ?")
        params.append(batch_id)
    if job_type:
        clauses.append("type = ?")
        params.append(job_type)
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    params.append(limit)
    db = await get_db()
    cur = await db.execute(
        f"SELECT * FROM job {where} ORDER BY priority ASC, created_at ASC, rowid ASC LIMIT ?",
        params,
    )
    return [dict(r) for r in await cur.fetchall()]


async def list_actionable_jobs(*, limit: int = 10) -> list[dict[str, Any]]:
    """Return PENDING jobs whose retry window has elapsed, ordered by priority then FIFO."""
    db = await get_db()
    cur = await db.execute(
        """
        SELECT * FROM job
        WHERE status = 'PENDING'
          AND (next_retry_at IS NULL OR next_retry_at <= strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
        ORDER BY priority ASC, created_at ASC, rowid ASC
        LIMIT ?
        """,
        (limit,),
    )
    return [dict(r) for r in await cur.fetchall()]


async def claim_job_if_pending(job_id: str) -> bool:
    """Atomically transition a PENDING job to PROCESSING."""
    db = await get_db()
    cur = await db.execute(
        """
        UPDATE job
        SET status = 'PROCESSING', updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
        WHERE id = ? AND status = 'PENDING'
        """,
        (job_id,),
    )
    await db.commit()
    return cur.rowcount > 0


async def update_job(job_id: str, **fields: Any) -> Optional[dict[str, Any]]:
    allowed = {
        "thread_id",
        "profile_id",
        "status",
        "result_json",
        "error_message",
        "retry_count",
        "next_retry_at",
    }
    updates = {k: v for k, v in fields.items() if k in allowed}
    if not updates:
        return await get_job(job_id)
    cols = ", ".join(f"{k} = ?" for k in updates)
    vals = list(updates.values()) + [job_id]
    db = await get_db()
    await db.execute(
        f"UPDATE job SET {cols}, updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now') WHERE id = ?",
        vals,
    )
    await db.commit()
    return await get_job(job_id)


async def cancel_job(job_id: str) -> Optional[dict[str, Any]]:
    """Cancel a PENDING job; returns updated row or None if not found."""
    db = await get_db()
    await db.execute(
        """
        UPDATE job
        SET status = 'CANCELLED', updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
        WHERE id = ? AND status = 'PENDING'
        """,
        (job_id,),
    )
    await db.commit()
    return await get_job(job_id)


async def cancel_batch_pending_jobs(batch_id: str) -> int:
    db = await get_db()
    cur = await db.execute(
        """
        UPDATE job
        SET status = 'CANCELLED', updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
        WHERE batch_id = ? AND status = 'PENDING'
        """,
        (batch_id,),
    )
    await db.commit()
    return cur.rowcount


async def reset_stale_processing_jobs() -> int:
    db = await get_db()
    cur = await db.execute(
        """
        UPDATE job
        SET status = 'PENDING',
            error_message = 'reset: stale PROCESSING on startup',
            updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
        WHERE status = 'PROCESSING'
        """
    )
    await db.commit()
    return cur.rowcount


async def get_queue_position(job: dict[str, Any]) -> Optional[int]:
    """Return 1-based queue position for a PENDING job, else None."""
    if job.get("status") != "PENDING":
        return None
    db = await get_db()
    cur = await db.execute(
        """
        SELECT COUNT(*) AS cnt FROM job
        WHERE status = 'PENDING'
          AND (
            priority < ?
            OR (priority = ? AND created_at < ?)
            OR (priority = ? AND created_at = ? AND rowid <= (SELECT rowid FROM job WHERE id = ?))
          )
        """,
        (
            job["priority"],
            job["priority"],
            job["created_at"],
            job["priority"],
            job["created_at"],
            job["id"],
        ),
    )
    row = await cur.fetchone()
    return int(row["cnt"]) if row else 1


async def get_queue_counts() -> dict[str, int]:
    db = await get_db()
    cur = await db.execute("SELECT status, COUNT(*) AS cnt FROM job GROUP BY status")
    counts = {"PENDING": 0, "PROCESSING": 0, "COMPLETED": 0, "FAILED": 0, "CANCELLED": 0}
    for row in await cur.fetchall():
        counts[row["status"]] = int(row["cnt"])
    return counts
