"""Pure-Python Noise_XX_25519_AESGCM_SHA256 client & HTTP-over-Noise multiplexer for muse.ai."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import logging
import os
import re
import struct
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, AsyncIterator, Optional
from urllib.parse import quote, urlencode

import websockets
from cryptography.hazmat.primitives.asymmetric.x25519 import (
    X25519PrivateKey,
    X25519PublicKey,
)
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from server.services.asset_store import image_dimensions
from server.services.bridge_client import BridgeClient
from server.services.muse_api_client import DEFAULT_USER_AGENT, MUSE_BASE_URL, MuseApiClient

logger = logging.getLogger(__name__)

NOISE_PROTOCOL_NAME = b"Noise_XX_25519_AESGCM_SHA256"
MAX_NOISE_CHUNK_BYTES = 65489
UPLOAD_CHUNK_BYTES = 524288  # 512 KiB
GATEWAY_HOST = "hatch.metaaivm.com"
GATEWAY_PATH = "/v1/noise"

SERVICE_DAEMON = 0
SERVICE_SENTINEL = 1

_CAPABILITIES = [
    "chat_cancel",
    "custom_reactions",
    "custom_reactions_facebook_thumbs_up_v1",
    "delta_stream",
]
_SANDBOX_MD_RE = re.compile(r"sandbox://([^\s)\"'>]+\.(?:webp|png|jpe?g))", re.IGNORECASE)


class NoiseError(RuntimeError):
    """Base error for direct Noise transport calls."""

    def __init__(self, message: str, *, status: int = 502, error_code: str = "NOISE_ERROR") -> None:
        super().__init__(message)
        self.status = status
        self.error_code = error_code


class NoiseUnsupportedVmError(NoiseError):
    """Raised when the account uses hatch_cvm (requires browser IndexedDB key)."""

    def __init__(self, vm_type: str) -> None:
        super().__init__(
            f"VM type '{vm_type}' is not supported by pure-Python Noise client",
            status=422,
            error_code="NOISE_UNSUPPORTED_VM",
        )


class NoiseAuthError(NoiseError):
    """Raised when session cookies or admission tokens are rejected (401/403)."""

    def __init__(self, message: str, *, status: int = 401) -> None:
        super().__init__(message, status=status, error_code="AUTH_REQUIRED")


class NoiseQuotaError(NoiseError):
    """Raised when Muse reports model lock or quota exhaustion."""

    def __init__(self, message: str, *, status: int = 429) -> None:
        super().__init__(message, status=status, error_code="QUOTA_EXHAUSTED")


class NoiseTransportError(NoiseError):
    """Raised on Noise WebSocket disconnect, timeout, or stream reset."""


# ---------------------------------------------------------------------------
# Protobuf Wire Codec (noise_transport.proto & noise_envelope.proto)
# ---------------------------------------------------------------------------

def _encode_varint(value: int) -> bytes:
    if value < 0:
        value &= (1 << 64) - 1
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            break
    return bytes(out)


def _decode_varint(buf: bytes, pos: int) -> tuple[int, int]:
    result = 0
    shift = 0
    while True:
        if pos >= len(buf):
            raise ValueError("Truncated varint")
        b = buf[pos]
        pos += 1
        result |= (b & 0x7F) << shift
        if not (b & 0x80):
            return result, pos
        shift += 7
        if shift >= 70:
            raise ValueError("Varint overflow")


def _to_signed_i64(val: int) -> int:
    val &= (1 << 64) - 1
    return val - (1 << 64) if val >= (1 << 63) else val


def _pb_varint(field_num: int, val: int) -> bytes:
    return _encode_varint((field_num << 3) | 0) + _encode_varint(val)


def _pb_bytes(field_num: int, data: bytes) -> bytes:
    return _encode_varint((field_num << 3) | 2) + _encode_varint(len(data)) + data


def _pb_str(field_num: int, text: str) -> bytes:
    return _pb_bytes(field_num, text.encode("utf-8"))


def _pb_iter_fields(buf: bytes):
    pos = 0
    n = len(buf)
    while pos < n:
        tag, pos = _decode_varint(buf, pos)
        field_num = tag >> 3
        wire_type = tag & 0x07
        if wire_type == 0:
            val, pos = _decode_varint(buf, pos)
            yield field_num, wire_type, val
        elif wire_type == 2:
            length, pos = _decode_varint(buf, pos)
            end = pos + length
            if end > n:
                raise ValueError("Truncated length-delimited field")
            yield field_num, wire_type, buf[pos:end]
            pos = end
        elif wire_type == 5:
            pos += 4
        elif wire_type == 1:
            pos += 8
        else:
            raise ValueError(f"Unsupported protobuf wire type: {wire_type}")


def encode_noise_transport_frame(chunk_id: int, chunk_index: int, total_chunks: int, payload: bytes) -> bytes:
    return (
        _pb_varint(1, chunk_id)
        + _pb_varint(2, chunk_index)
        + _pb_varint(3, total_chunks)
        + _pb_bytes(4, payload)
    )


def decode_noise_transport_frame(buf: bytes) -> tuple[int, int, int, bytes]:
    chunk_id = 0
    chunk_index = 0
    total_chunks = 1
    payload = b""
    for fnum, wtype, val in _pb_iter_fields(buf):
        if fnum == 1 and wtype == 0:
            chunk_id = _to_signed_i64(val)
        elif fnum == 2 and wtype == 0:
            chunk_index = val
        elif fnum == 3 and wtype == 0:
            total_chunks = val
        elif fnum == 4 and wtype == 2:
            payload = val
    return chunk_id, chunk_index, total_chunks, payload


def encode_service_request(service: int, payload: bytes) -> bytes:
    out = bytearray()
    if service != 0:
        out += _pb_varint(1, service)
    if payload:
        out += _pb_bytes(2, payload)
    return bytes(out)


def decode_service_response(buf: bytes) -> bytes:
    for fnum, wtype, val in _pb_iter_fields(buf):
        if fnum == 1 and wtype == 2:
            return val
    return b""


def encode_header(key: str, value: str) -> bytes:
    return _pb_str(1, key) + _pb_str(2, value)


def decode_header(buf: bytes) -> tuple[str, str]:
    k = ""
    v = ""
    for fnum, wtype, val in _pb_iter_fields(buf):
        if fnum == 1 and wtype == 2:
            k = val.decode("utf-8", errors="replace")
        elif fnum == 2 and wtype == 2:
            v = val.decode("utf-8", errors="replace")
    return k, v


def encode_application_request(
    verb: str,
    path: str,
    headers: list[tuple[str, str]],
    body: bytes,
    end_body: bool,
) -> bytes:
    out = bytearray()
    if verb:
        out += _pb_str(1, verb)
    if path:
        out += _pb_str(2, path)
    for k, v in headers:
        out += _pb_bytes(3, encode_header(k, v))
    if body:
        out += _pb_bytes(4, body)
    if end_body:
        out += _pb_varint(5, 1)
    return bytes(out)


def encode_service_frame_request(stream_id: int, app_req_bytes: bytes) -> bytes:
    return _pb_varint(1, stream_id) + _pb_bytes(2, app_req_bytes)


def encode_service_frame_reset(stream_id: int, code: int = 1, reason: str = "") -> bytes:
    reset_pb = _pb_varint(1, code) + (_pb_str(2, reason) if reason else b"")
    return _pb_varint(1, stream_id) + _pb_bytes(5, reset_pb)


@dataclass
class DecodedServiceFrame:
    stream_id: int
    kind: str  # "response" | "body_chunk" | "reset"
    status: int = 0
    headers: list[tuple[str, str]] = field(default_factory=list)
    data: bytes = b""
    end_body: bool = False
    reset_code: int = 0
    reset_reason: str = ""


def decode_service_frame(buf: bytes) -> DecodedServiceFrame:
    stream_id = 0
    kind = ""
    status = 0
    headers: list[tuple[str, str]] = []
    data = b""
    end_body = False
    reset_code = 0
    reset_reason = ""

    for fnum, wtype, val in _pb_iter_fields(buf):
        if fnum == 1 and wtype == 0:
            stream_id = _to_signed_i64(val)
        elif fnum == 3 and wtype == 2:
            kind = "response"
            for rf, rw, rv in _pb_iter_fields(val):
                if rf == 1 and rw == 0:
                    status = rv
                elif rf == 2 and rw == 2:
                    headers.append(decode_header(rv))
                elif rf == 3 and rw == 2:
                    data = rv
                elif rf == 4 and rw == 0:
                    end_body = bool(rv)
        elif fnum == 4 and wtype == 2:
            kind = "body_chunk"
            for bf, bw, bv in _pb_iter_fields(val):
                if bf == 1 and bw == 2:
                    data = bv
                elif bf == 2 and bw == 0:
                    end_body = bool(bv)
        elif fnum == 5 and wtype == 2:
            kind = "reset"
            for xf, xw, xv in _pb_iter_fields(val):
                if xf == 1 and xw == 0:
                    reset_code = xv
                elif xf == 2 and xw == 2:
                    reset_reason = xv.decode("utf-8", errors="replace")

    return DecodedServiceFrame(
        stream_id=stream_id,
        kind=kind,
        status=status,
        headers=headers,
        data=data,
        end_body=end_body,
        reset_code=reset_code,
        reset_reason=reset_reason,
    )


# ---------------------------------------------------------------------------
# Noise_XX_25519_AESGCM_SHA256 State Machine
# ---------------------------------------------------------------------------

def _hmac_sha256(key: bytes, data: bytes) -> bytes:
    return hmac.new(key, data, hashlib.sha256).digest()


def _hkdf_2(ck: bytes, ikm: bytes) -> tuple[bytes, bytes]:
    prk = _hmac_sha256(ck, ikm)
    t1 = _hmac_sha256(prk, b"\x01")
    t2 = _hmac_sha256(prk, t1 + b"\x02")
    return t1, t2


class CipherState:
    def __init__(self) -> None:
        self._aead: Optional[AESGCM] = None
        self._nonce: int = 0

    def initialize_key(self, key: bytes) -> None:
        self._aead = AESGCM(key)
        self._nonce = 0

    def _iv(self) -> bytes:
        n = self._nonce
        self._nonce += 1
        return b"\x00\x00\x00\x00" + struct.pack(">Q", n)

    def encrypt_with_ad(self, ad: bytes, plaintext: bytes) -> bytes:
        if self._aead is None:
            return plaintext
        return self._aead.encrypt(self._iv(), plaintext, ad)

    def decrypt_with_ad(self, ad: bytes, ciphertext: bytes) -> bytes:
        if self._aead is None:
            return ciphertext
        return self._aead.decrypt(self._iv(), ciphertext, ad)


class NoiseXXHandshake:
    """Noise_XX_25519_AESGCM_SHA256 handshake matching muse.ai ingress."""

    def __init__(self) -> None:
        padded = NOISE_PROTOCOL_NAME.ljust(32, b"\x00")
        self.ck = padded
        self.h = hashlib.sha256(padded).digest()
        self.cipher = CipherState()
        self.e_priv: Optional[X25519PrivateKey] = None
        self.s_priv: Optional[X25519PrivateKey] = None
        self.re_pub: Optional[X25519PublicKey] = None
        self.rs_pub: Optional[X25519PublicKey] = None

    def _mix_hash(self, data: bytes) -> None:
        self.h = hashlib.sha256(self.h + data).digest()

    def _mix_key(self, ikm: bytes) -> None:
        self.ck, k = _hkdf_2(self.ck, ikm)
        self.cipher = CipherState()
        self.cipher.initialize_key(k)

    def _encrypt_and_hash(self, plaintext: bytes) -> bytes:
        ct = self.cipher.encrypt_with_ad(self.h, plaintext)
        self._mix_hash(ct)
        return ct

    def _decrypt_and_hash(self, ciphertext: bytes) -> bytes:
        pt = self.cipher.decrypt_with_ad(self.h, ciphertext)
        self._mix_hash(ciphertext)
        return pt

    def write_message_1(self) -> bytes:
        self.e_priv = X25519PrivateKey.generate()
        e_pub = self.e_priv.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
        self._mix_hash(e_pub)
        payload = _pb_bytes(1, os.urandom(32))
        ct = self._encrypt_and_hash(payload)
        return e_pub + ct

    def read_message_2(self, msg2: bytes) -> bytes:
        if len(msg2) < 96:
            raise NoiseTransportError(f"Noise message 2 too short ({len(msg2)} < 96)")
        assert self.e_priv is not None
        re_bytes = msg2[:32]
        self.re_pub = X25519PublicKey.from_public_bytes(re_bytes)
        self._mix_hash(re_bytes)
        self._mix_key(self.e_priv.exchange(self.re_pub))

        rs_bytes = self._decrypt_and_hash(msg2[32:80])
        self.rs_pub = X25519PublicKey.from_public_bytes(rs_bytes)
        self._mix_key(self.e_priv.exchange(self.rs_pub))

        return self._decrypt_and_hash(msg2[80:])

    def write_message_3(self, payload: bytes = b"") -> bytes:
        assert self.re_pub is not None
        self.s_priv = X25519PrivateKey.generate()
        s_pub = self.s_priv.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
        enc_s = self._encrypt_and_hash(s_pub)
        self._mix_key(self.s_priv.exchange(self.re_pub))
        enc_p = self._encrypt_and_hash(payload)
        return enc_s + enc_p

    def split(self) -> tuple[CipherState, CipherState]:
        k_c2s, k_s2c = _hkdf_2(self.ck, b"")
        c_send = CipherState()
        c_send.initialize_key(k_c2s)
        c_recv = CipherState()
        c_recv.initialize_key(k_s2c)
        return c_send, c_recv


# ---------------------------------------------------------------------------
# Path & Event Helpers
# ---------------------------------------------------------------------------

def normalize_vm_path(raw: str) -> str:
    p = raw.split("?", 1)[0].split("#", 1)[0].strip()
    if p.startswith("sandbox://"):
        p = p[len("sandbox://") :]
    return p.lstrip("/")


def _is_image_path(path: str) -> bool:
    low = path.lower()
    return any(low.endswith(ext) for ext in (".webp", ".png", ".jpg", ".jpeg"))


def _mime_from_path(path: str, header_ct: str = "") -> str:
    ct = header_ct.split(";", 1)[0].strip().lower()
    if ct.startswith("image/"):
        return ct
    low = path.lower()
    if low.endswith(".png"):
        return "image/png"
    if low.endswith(".jpg") or low.endswith(".jpeg"):
        return "image/jpeg"
    return "image/webp"


def extract_image_paths(obj: Any) -> list[str]:
    paths: list[str] = []

    def _add(raw: str) -> None:
        norm = normalize_vm_path(raw)
        if _is_image_path(norm) and norm not in paths:
            paths.append(norm)

    def _walk(node: Any) -> None:
        if isinstance(node, dict):
            for k, v in node.items():
                if k in ("path", "file_path", "image_path", "src", "url", "uri") and isinstance(v, str):
                    _add(v)
                elif k in ("fallback_text", "content", "display_text") and isinstance(v, str):
                    for match in _SANDBOX_MD_RE.findall(v):
                        _add(match)
                else:
                    _walk(v)
        elif isinstance(node, list):
            for item in node:
                _walk(item)

    _walk(obj)
    return paths


def _is_subagent_event(payload: dict[str, Any]) -> bool:
    lane = payload.get("stream_lane") or payload.get("transcript_surface")
    return lane == "subagent"


def _event_matches_turn(
    payload: dict[str, Any],
    *,
    turn_node_id: str,
    active_msg_id: Optional[str],
) -> bool:
    """Return True if a subscribe event belongs to the active turn rather than a replayed prior turn."""
    ctx = payload.get("chat_context")
    if isinstance(ctx, dict):
        dev = ctx.get("device_id")
        if isinstance(dev, str) and dev and dev != turn_node_id:
            return False
    if active_msg_id:
        msg_id = payload.get("message_id")
        if isinstance(msg_id, str) and msg_id and msg_id != active_msg_id:
            # Allow message.user or events carrying explicit matching device_id
            if not (isinstance(ctx, dict) and ctx.get("device_id") == turn_node_id):
                return False
    return True


def _classify_error_text(text: str, status: int = 502) -> NoiseError:
    low = text.lower()
    if status in (401, 403) or "auth" in low or "unauthorized" in low:
        return NoiseAuthError(text, status=status if status in (401, 403) else 401)
    if (
        status == 429
        or "quota" in low
        or "rate_limit" in low
        or "limit reached" in low
        or "out of credits" in low
        or "inference_model_locked" in low
        or "unusual activity" in low
    ):
        return NoiseQuotaError(text, status=429)
    return NoiseTransportError(text, status=status)


# ---------------------------------------------------------------------------
# Multiplexed Noise Session
# ---------------------------------------------------------------------------

class NoiseSession:
    """Single authenticated Noise WebSocket session supporting concurrent HTTP-over-Noise streams."""

    def __init__(
        self,
        ws: Any,
        send_cipher: CipherState,
        recv_cipher: CipherState,
        *,
        vm_id: str,
        profile_id: Optional[str] = None,
    ) -> None:
        self.ws = ws
        self.vm_id = vm_id
        self.profile_id = profile_id
        self._send_cipher = send_cipher
        self._recv_cipher = recv_cipher
        self._next_stream_id = 1
        self._send_lock = asyncio.Lock()
        self._assemblies: dict[int, dict[str, Any]] = {}
        self._streams: dict[int, asyncio.Queue[DecodedServiceFrame]] = {}
        self._reader_task: Optional[asyncio.Task[None]] = None
        self._closed = False
        self._close_reason: Optional[str] = None
        self.created_at = time.monotonic()

    @property
    def is_alive(self) -> bool:
        if self._closed:
            return False
        if self._reader_task is not None and self._reader_task.done():
            return False
        return True

    def start(self) -> None:
        self._reader_task = asyncio.create_task(self._read_loop())

    async def close(self) -> None:
        self._closed = True
        if self._reader_task and not self._reader_task.done():
            self._reader_task.cancel()
            try:
                await self._reader_task
            except asyncio.CancelledError:
                pass
        try:
            await self.ws.close()
        except Exception:
            pass

    def _reassemble(self, plaintext: bytes) -> Optional[bytes]:
        chunk_id, chunk_idx, total_chunks, payload = decode_noise_transport_frame(plaintext)
        if total_chunks < 1 or total_chunks > 256:
            raise NoiseTransportError(f"Invalid NoiseTransportFrame total_chunks={total_chunks}")
        if total_chunks == 1:
            return payload
        entry = self._assemblies.get(chunk_id)
        if entry is None:
            entry = {"total": total_chunks, "chunks": {}}
            self._assemblies[chunk_id] = entry
        entry["chunks"][chunk_idx] = payload
        if len(entry["chunks"]) < total_chunks:
            return None
        self._assemblies.pop(chunk_id, None)
        return b"".join(entry["chunks"][i] for i in range(total_chunks))

    async def _read_loop(self) -> None:
        try:
            async for raw in self.ws:
                if not isinstance(raw, (bytes, bytearray)):
                    continue
                pt = self._recv_cipher.decrypt_with_ad(b"", bytes(raw))
                assembled = self._reassemble(pt)
                if assembled is None:
                    continue
                svc_payload = decode_service_response(assembled)
                if not svc_payload:
                    continue
                frame = decode_service_frame(svc_payload)
                q = self._streams.get(frame.stream_id)
                if q is not None:
                    await q.put(frame)
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            self._closed = True
            self._close_reason = str(exc) or type(exc).__name__
            for q in self._streams.values():
                await q.put(
                    DecodedServiceFrame(
                        stream_id=-1,
                        kind="reset",
                        reset_code=5,
                        reset_reason=f"ws_closed: {self._close_reason}",
                    )
                )

    async def _send_service_frame(self, service: int, frame_bytes: bytes) -> None:
        if not self.is_alive:
            raise NoiseTransportError(f"Noise session closed ({self._close_reason or 'disconnected'})")
        envelope = encode_service_request(service, frame_bytes)
        total = max(1, (len(envelope) + MAX_NOISE_CHUNK_BYTES - 1) // MAX_NOISE_CHUNK_BYTES)
        chunk_id = int.from_bytes(os.urandom(8), "little") & ((1 << 63) - 1)
        async with self._send_lock:
            for idx in range(total):
                part = envelope[idx * MAX_NOISE_CHUNK_BYTES : (idx + 1) * MAX_NOISE_CHUNK_BYTES]
                raw_frame = encode_noise_transport_frame(chunk_id, idx, total, part)
                encrypted = self._send_cipher.encrypt_with_ad(b"", raw_frame)
                await self.ws.send(encrypted)

    def _open_stream(
        self,
        verb: str,
        path: str,
        *,
        body: bytes = b"",
        extra_headers: Optional[list[tuple[str, str]]] = None,
    ) -> tuple[int, asyncio.Queue[DecodedServiceFrame], bytes]:
        stream_id = self._next_stream_id
        self._next_stream_id += 1
        headers: list[tuple[str, str]] = [
            ("x-request-id", str(uuid.uuid4())),
            ("Accept-Encoding", "identity"),
            ("Accept-Language", "en-US"),
        ]
        if verb != "GET" and body:
            headers.insert(0, ("Content-Type", "application/json"))
        if extra_headers:
            headers.extend(extra_headers)
        app_req = encode_application_request(verb, path, headers, body, end_body=True)
        frame_bytes = encode_service_frame_request(stream_id, app_req)
        q: asyncio.Queue[DecodedServiceFrame] = asyncio.Queue()
        self._streams[stream_id] = q
        return stream_id, q, frame_bytes

    async def request(
        self,
        verb: str,
        path: str,
        *,
        json_body: Any = None,
        service: int = SERVICE_DAEMON,
        timeout: float = 30.0,
    ) -> tuple[int, dict[str, str], bytes]:
        body = b"" if json_body is None else json.dumps(json_body).encode("utf-8")
        stream_id, q, frame_bytes = self._open_stream(verb.upper(), path, body=body)
        try:
            await self._send_service_frame(service, frame_bytes)
            status = 0
            resp_headers: dict[str, str] = {}
            chunks: list[bytes] = []
            while True:
                frame = await asyncio.wait_for(q.get(), timeout=timeout)
                if frame.kind == "response":
                    status = frame.status
                    resp_headers = {k.lower(): v for k, v in frame.headers}
                    if frame.data:
                        chunks.append(frame.data)
                    if frame.end_body:
                        return status, resp_headers, b"".join(chunks)
                elif frame.kind == "body_chunk":
                    if frame.data:
                        chunks.append(frame.data)
                    if frame.end_body:
                        return status, resp_headers, b"".join(chunks)
                elif frame.kind == "reset":
                    raise NoiseTransportError(
                        f"Noise stream {stream_id} reset ({frame.reset_code}): {frame.reset_reason}"
                    )
        except asyncio.TimeoutError as exc:
            try:
                await self._send_service_frame(service, encode_service_frame_reset(stream_id, 2, "timeout"))
            except Exception:
                pass
            raise NoiseTransportError(f"Noise request timeout on {verb} {path} ({timeout}s)") from exc
        finally:
            self._streams.pop(stream_id, None)

    async def stream_ndjson(
        self,
        verb: str,
        path: str,
        *,
        json_body: Any = None,
        service: int = SERVICE_DAEMON,
        idle_timeout: float = 120.0,
    ) -> AsyncIterator[dict[str, Any]]:
        body = b"" if json_body is None else json.dumps(json_body).encode("utf-8")
        stream_id, q, frame_bytes = self._open_stream(verb.upper(), path, body=body)
        await self._send_service_frame(service, frame_bytes)
        buf = ""
        ended_naturally = False
        try:
            while True:
                frame = await asyncio.wait_for(q.get(), timeout=idle_timeout)
                if frame.kind == "response":
                    if frame.status >= 400:
                        err_txt = frame.data.decode("utf-8", errors="replace")
                        raise _classify_error_text(f"HTTP {frame.status} on {path}: {err_txt}", status=frame.status)
                    if frame.data:
                        buf += frame.data.decode("utf-8", errors="replace")
                    while "\n" in buf:
                        line, buf = buf.split("\n", 1)
                        line = line.strip()
                        if line:
                            yield json.loads(line)
                    if frame.end_body:
                        ended_naturally = True
                        if buf.strip():
                            yield json.loads(buf.strip())
                        return
                elif frame.kind == "body_chunk":
                    if frame.data:
                        buf += frame.data.decode("utf-8", errors="replace")
                    while "\n" in buf:
                        line, buf = buf.split("\n", 1)
                        line = line.strip()
                        if line:
                            yield json.loads(line)
                    if frame.end_body:
                        ended_naturally = True
                        if buf.strip():
                            yield json.loads(buf.strip())
                        return
                elif frame.kind == "reset":
                    ended_naturally = True
                    raise NoiseTransportError(
                        f"Noise stream {stream_id} reset ({frame.reset_code}): {frame.reset_reason}"
                    )
        except asyncio.TimeoutError as exc:
            raise NoiseTransportError(f"Noise stream idle timeout on {path} ({idle_timeout}s)") from exc
        finally:
            self._streams.pop(stream_id, None)
            if not ended_naturally and self.is_alive:
                try:
                    await self._send_service_frame(service, encode_service_frame_reset(stream_id, 1, "client closed"))
                except Exception:
                    pass

    async def upload_file(self, filename: str, raw_bytes: bytes) -> str:
        """Upload binary bytes into Muse VM workspace via chunked /fs/write + /fs/stat + /fs/rename."""
        p = Path(filename or "upload.png")
        stem = re.sub(r"[^a-zA-Z0-9._-]", "_", p.stem) or "upload"
        ext = re.sub(r"[^a-zA-Z0-9.]", "_", p.suffix) or ".png"
        dest_path = f"workspace/user/files/{stem}_{uuid.uuid4().hex[:8]}{ext}"

        total_bytes = len(raw_bytes)
        total_chunks = max(1, (total_bytes + UPLOAD_CHUNK_BYTES - 1) // UPLOAD_CHUNK_BYTES)
        staged = total_chunks > 1
        part_path = f"workspace/user/files/.upload-{uuid.uuid4()}.part" if staged else dest_path

        try:
            for idx in range(total_chunks):
                chunk = raw_bytes[idx * UPLOAD_CHUNK_BYTES : (idx + 1) * UPLOAD_CHUNK_BYTES]
                b64 = base64.b64encode(chunk).decode("ascii")
                st, _, resp_b = await self.request(
                    "POST",
                    "/fs/write",
                    json_body={
                        "path": part_path,
                        "data_base64": b64,
                        "overwrite": idx == 0,
                        "append": idx != 0,
                        "create_parent": idx == 0,
                    },
                    timeout=60.0,
                )
                if st >= 400:
                    raise NoiseTransportError(
                        f"/fs/write failed (HTTP {st}): {resp_b.decode('utf-8', errors='replace')[:300]}"
                    )

            if staged:
                st_stat, _, stat_b = await self.request(
                    "POST",
                    "/fs/stat",
                    json_body={"path": part_path},
                    timeout=20.0,
                )
                if st_stat >= 400:
                    raise NoiseTransportError(f"/fs/stat failed (HTTP {st_stat})")
                stat_data = json.loads(stat_b.decode("utf-8"))
                if stat_data.get("kind") != "file" or int(stat_data.get("size", -1)) != total_bytes:
                    raise NoiseTransportError(
                        f"Uploaded file size mismatch (expected {total_bytes}, got {stat_data})"
                    )
                st_ren, _, ren_b = await self.request(
                    "POST",
                    "/fs/rename",
                    json_body={
                        "source": part_path,
                        "destination": dest_path,
                        "create_parent": True,
                        "overwrite": True,
                    },
                    timeout=20.0,
                )
                if st_ren >= 400:
                    raise NoiseTransportError(
                        f"/fs/rename failed (HTTP {st_ren}): {ren_b.decode('utf-8', errors='replace')[:300]}"
                    )
        except Exception:
            if staged and self.is_alive:
                try:
                    await self.request("POST", "/fs/delete", json_body={"path": part_path, "recursive": False})
                except Exception:
                    pass
            raise

        return dest_path

    async def fetch_raw(self, vm_path: str, *, timeout: float = 45.0) -> tuple[bytes, str]:
        """Download full-resolution binary file from Muse VM via GET /fs/raw/{*path}."""
        clean = normalize_vm_path(vm_path)
        encoded = "/".join(quote(seg, safe="") for seg in clean.split("/") if seg)
        st, hdrs, data = await self.request("GET", f"/fs/raw/{encoded}", timeout=timeout)
        if st >= 400 or not data:
            raise NoiseTransportError(
                f"GET /fs/raw/{encoded} failed (HTTP {st}, bytes={len(data)})",
                status=st or 502,
            )
        return data, _mime_from_path(clean, hdrs.get("content-type", ""))

    async def get_latest_chat_event_seq(self, session_id: str) -> int:
        """Fetch the highest historical chat_event seq for an existing thread so subscribe skips old turns."""
        if not session_id:
            return 0
        try:
            st, _, body = await self.request(
                "GET",
                f"/chat/history?session_id={quote(session_id, safe='')}&limit=200",
                timeout=15.0,
            )
            if st >= 400 or not body:
                return 0
            data = json.loads(body.decode("utf-8"))
            res = data.get("result") if isinstance(data.get("result"), dict) else data
            events = res.get("chat_events") if isinstance(res, dict) else None
            if not isinstance(events, list):
                return 0
            max_seq = 0
            for ev in events:
                if isinstance(ev, dict):
                    s = ev.get("seq")
                    if isinstance(s, int) and s > max_seq:
                        max_seq = s
            return max_seq
        except Exception as exc:
            logger.debug("Failed to read /chat/history seq for %s: %s", session_id, exc)
            return 0

    async def deny_approval(self, approval_id: str) -> None:
        """Auto-deny inline approvals so unattended automation never stalls waiting on UI."""
        if not approval_id or not self.is_alive:
            return
        try:
            st, _, _ = await self.request(
                "POST",
                f"/approvals/{quote(approval_id, safe='')}/decide",
                json_body={"approval_id": approval_id, "decision": "deny"},
                service=SERVICE_SENTINEL,
                timeout=10.0,
            )
            logger.info("Auto-denied inline approval %s (HTTP %s)", approval_id, st)
        except Exception as exc:
            logger.debug("Failed to auto-deny approval %s: %s", approval_id, exc)


# ---------------------------------------------------------------------------
# Connection Manager & Turn Execution
# ---------------------------------------------------------------------------

class NoiseClientManager:
    """Connects, caches, and executes turns over Noise_XX for synced profiles."""

    def __init__(self, bridge: BridgeClient) -> None:
        self._bridge = bridge
        self._api = MuseApiClient(bridge)
        self._sessions: dict[str, NoiseSession] = {}
        self._connect_locks: dict[str, asyncio.Lock] = {}

    def _lock_for(self, profile_id: str) -> asyncio.Lock:
        lock = self._connect_locks.get(profile_id)
        if lock is None:
            lock = asyncio.Lock()
            self._connect_locks[profile_id] = lock
        return lock

    async def invalidate(self, profile_id: str) -> None:
        sess = self._sessions.pop(profile_id, None)
        if sess is not None:
            await sess.close()

    async def close_all(self) -> None:
        for pid in list(self._sessions.keys()):
            await self.invalidate(pid)

    async def get_session(self, profile_id: str, *, force_reconnect: bool = False) -> NoiseSession:
        async with self._lock_for(profile_id):
            existing = self._sessions.get(profile_id)
            if existing is not None and existing.is_alive and not force_reconnect:
                return existing
            if existing is not None:
                await existing.close()
                self._sessions.pop(profile_id, None)

            sess = await self._connect_profile(profile_id)
            self._sessions[profile_id] = sess
            return sess

    async def _connect_profile(self, profile_id: str) -> NoiseSession:
        ctx = self._bridge.get_session_context(profile_id, include_secrets=True)
        if not ctx or not ctx.get("cookie_header"):
            raise NoiseAuthError(f"No synced cookies for profile '{profile_id}'")

        sess_res = await self._api.get_session(profile_id=profile_id, fallback_to_extension=False)
        if not sess_res.get("ok"):
            st = int(sess_res.get("status") or 502)
            err = str(sess_res.get("error") or "Failed to fetch /api/session")
            if st in (401, 403):
                raise NoiseAuthError(f"Muse /api/session rejected ({err})", status=st)
            raise NoiseTransportError(f"Muse /api/session failed: {err}", status=st)

        sess_data = sess_res.get("data") or {}
        if not isinstance(sess_data, dict) or not sess_data.get("vm_id") or not sess_data.get("endpoint_url"):
            raise NoiseTransportError(f"Unexpected /api/session payload: {sess_data!r}")

        vm_type = str(sess_data.get("vm_type") or "hatch_vm")
        if vm_type != "hatch_vm":
            raise NoiseUnsupportedVmError(vm_type)

        vm_id = str(sess_data["vm_id"])
        endpoint_url = str(sess_data["endpoint_url"])
        user_agent = str(ctx.get("user_agent") or DEFAULT_USER_AGENT)

        # Wake VM proactively if it reports non-RUNNING
        vm_state = str(sess_data.get("vm_state") or "").upper()
        if vm_state and vm_state not in ("RUNNING", "UNKNOWN"):
            logger.info("Waking Muse VM %s (current state=%s)...", vm_id, vm_state)
            await self._api.wake_vm(vm_id=vm_id, profile_id=profile_id, confirm=True)

        last_exc: Optional[Exception] = None
        for attempt in range(2):
            tok_res = await self._api.get_hatch_token(
                vm_address=endpoint_url,
                vm_name=vm_id,
                force_refresh=(attempt > 0),
                profile_id=profile_id,
            )
            if not tok_res.get("ok"):
                st = int(tok_res.get("status") or 502)
                err = str(tok_res.get("error") or "Token request failed")
                if st in (401, 403):
                    raise NoiseAuthError(f"Muse /api/hatch/token rejected ({err})", status=st)
                raise NoiseTransportError(f"Muse /api/hatch/token failed: {err}", status=st)

            tok_data = tok_res.get("data") or {}
            auth_token = tok_data.get("token")
            notary_token = tok_data.get("notary_token")
            if not auth_token:
                raise NoiseTransportError("Missing auth token from /api/hatch/token")

            params: list[tuple[str, str]] = [("vm_id", vm_id), ("auth_token", auth_token)]
            if notary_token:
                params.append(("notary_token", str(notary_token)))
            params.extend([
                ("app_id", "hatch-web"),
                ("app_version", "2"),
                ("request_id", str(uuid.uuid4())),
            ])
            ws_url = f"wss://{GATEWAY_HOST}{GATEWAY_PATH}?{urlencode(params)}"
            ws_headers = {"Origin": MUSE_BASE_URL, "User-Agent": user_agent}

            try:
                ws = await websockets.connect(
                    ws_url,
                    additional_headers=ws_headers,
                    max_size=4 * 1024 * 1024,
                    open_timeout=15.0,
                    ping_interval=20.0,
                    ping_timeout=20.0,
                )
                hs = NoiseXXHandshake()
                await ws.send(hs.write_message_1())
                msg2 = await asyncio.wait_for(ws.recv(), timeout=15.0)
                if not isinstance(msg2, (bytes, bytearray)):
                    await ws.close()
                    raise NoiseTransportError(f"Expected binary Noise msg2, got {type(msg2)}")
                hs.read_message_2(bytes(msg2))
                await ws.send(hs.write_message_3(b""))
                send_cipher, recv_cipher = hs.split()

                ns = NoiseSession(ws, send_cipher, recv_cipher, vm_id=vm_id, profile_id=profile_id)
                ns.start()
                return ns
            except Exception as exc:
                last_exc = exc
                logger.warning("Noise connect attempt %d failed for %s: %s", attempt + 1, profile_id, exc)
                if attempt == 0:
                    await self._api.wake_vm(vm_id=vm_id, profile_id=profile_id, confirm=True)

        raise NoiseTransportError(f"Failed to establish Noise connection: {last_exc}")

    async def execute_turn(
        self,
        *,
        profile_id: str,
        prompt: str,
        session_id: Optional[str] = None,
        create_image: bool = False,
        attachments: Optional[list[dict[str, str]]] = None,
        timeout: float = 150.0,
    ) -> AsyncIterator[dict[str, Any]]:
        """Run one chat/image turn over Noise and yield delta events followed by done."""
        noise = await self.get_session(profile_id)
        target_sid = session_id or str(uuid.uuid4())

        # 1. Upload reference images via /fs/write -> file_ref
        items: list[dict[str, Any]] = []
        for att in attachments or []:
            b64 = att.get("base64") or ""
            if not b64:
                continue
            raw_bytes = base64.b64decode(b64)
            fname = att.get("filename") or "reference.png"
            mime = att.get("mimeType") or "image/png"
            vm_path = await noise.upload_file(fname, raw_bytes)
            items.append({
                "type": "file_ref",
                "mime_type": mime,
                "path": vm_path,
                "filename": fname,
            })
        items.append({"type": "text", "text": prompt})

        # 2. If continuing an existing thread, record latest historical seq before sending turn
        after_chat_seq = await noise.get_latest_chat_event_seq(target_sid) if session_id else 0

        # 3. Send /chat/stream with a unique per-turn node_id (echoed in chat_context.device_id)
        turn_node_id = f"muse-kit-{uuid.uuid4().hex[:12]}"
        chat_req = {
            "items": items,
            "session_id": target_sid,
            "node_id": turn_node_id,
            "capabilities": _CAPABILITIES,
        }
        stream_ack_sid = target_sid
        stream_msg_id: Optional[str] = None
        async for ack in noise.stream_ndjson("POST", "/chat/stream", json_body=chat_req, idle_timeout=30.0):
            if isinstance(ack, dict):
                stream_ack_sid = ack.get("session_id") or stream_ack_sid
                stream_msg_id = ack.get("message_id") or stream_msg_id
                if ack.get("ok") is False or "error" in ack:
                    err_txt = str(ack.get("message") or ack.get("error") or ack)
                    raise _classify_error_text(err_txt)
            break

        # 4. Subscribe to thread events after prior history and isolate by turn_node_id / assistant_msg_id
        sub_body = {
            "after_stream_seq": 0,
            "after_chat_event_seq": after_chat_seq,
            "capabilities": _CAPABILITIES,
            "session_id": stream_ack_sid,
        }
        seen_seqs: set[int] = set()
        text_parts: list[str] = []
        image_paths: list[str] = []
        done_payload: dict[str, Any] = {}
        assistant_msg_id: Optional[str] = None
        turn_seen = not bool(session_id)
        handled_approvals: set[str] = set()
        turn_error: Optional[NoiseError] = None

        async def _consume_subscribe() -> None:
            nonlocal assistant_msg_id, done_payload, turn_error, turn_seen
            async for evt in noise.stream_ndjson(
                "POST",
                "/chat/subscribe",
                json_body=sub_body,
                idle_timeout=timeout,
            ):
                if not isinstance(evt, dict):
                    continue
                ev_name = evt.get("event")
                payload = evt.get("payload")
                if not isinstance(payload, dict):
                    continue

                if ev_name == "model_lock.updated" and payload.get("locked"):
                    turn_error = NoiseQuotaError("Model access is locked (inference_model_locked)")
                    return

                if ev_name in ("approvals.snapshot", "approval.requested", "approvals.updated"):
                    pending = payload.get("pending_approvals") or (
                        [payload] if payload.get("approval_id") else []
                    )
                    for app_item in pending:
                        if not isinstance(app_item, dict):
                            continue
                        aid = app_item.get("approval_id") or app_item.get("id")
                        app_sid = app_item.get("session_id")
                        if aid and aid not in handled_approvals and (not app_sid or app_sid == stream_ack_sid):
                            handled_approvals.add(aid)
                            asyncio.create_task(noise.deny_approval(str(aid)))
                    continue

                if _is_subagent_event(payload):
                    continue

                ev_sid = payload.get("session_id")
                if ev_sid and ev_sid != stream_ack_sid:
                    continue

                ctx = payload.get("chat_context")
                if isinstance(ctx, dict) and ctx.get("device_id") == turn_node_id:
                    turn_seen = True

                if ev_name == "message.user":
                    continue

                if not _event_matches_turn(
                    payload,
                    turn_node_id=turn_node_id,
                    active_msg_id=assistant_msg_id,
                ):
                    continue

                if ev_name == "delta.message_start":
                    turn_seen = True
                    assistant_msg_id = payload.get("message_id") or assistant_msg_id

                elif ev_name == "delta.text_append":
                    if not turn_seen:
                        continue
                    seq = payload.get("seq")
                    if isinstance(seq, int):
                        if seq in seen_seqs:
                            continue
                        seen_seqs.add(seq)
                    chunk = payload.get("text")
                    if chunk is None:
                        chunk = payload.get("delta") or ""
                    if chunk:
                        text_parts.append(str(chunk))
                        await delta_q.put({"event": "delta", "delta": str(chunk)})

                elif ev_name == "delta.presentation":
                    if not turn_seen:
                        continue
                    for p in extract_image_paths(payload):
                        if p not in image_paths:
                            image_paths.append(p)

                elif ev_name == "delta.message_done":
                    if not turn_seen:
                        continue
                    done_payload = payload
                    assistant_msg_id = payload.get("message_id") or assistant_msg_id
                    for p in extract_image_paths(payload):
                        if p not in image_paths:
                            image_paths.append(p)
                    status_val = str(payload.get("status") or "").lower()
                    if status_val in ("failed", "error"):
                        err_msg = str(payload.get("error") or payload.get("reason") or "Muse generation failed")
                        turn_error = _classify_error_text(err_msg)
                    return

                elif ev_name == "task.status":
                    if not turn_seen:
                        continue
                    st_val = str(payload.get("status") or "").lower()
                    if st_val in ("failed", "cancelled", "error"):
                        err_msg = str(payload.get("error") or payload.get("reason") or f"Muse task {st_val}")
                        turn_error = _classify_error_text(err_msg)
                        return

        delta_q: asyncio.Queue[Optional[dict[str, Any]]] = asyncio.Queue()

        async def _runner() -> None:
            try:
                await _consume_subscribe()
            except BaseException as exc:
                await delta_q.put({"_exc": exc})
            finally:
                await delta_q.put(None)

        sub_task = asyncio.create_task(_runner())
        try:
            while True:
                item = await asyncio.wait_for(delta_q.get(), timeout=timeout)
                if item is None:
                    break
                if "_exc" in item:
                    raise item["_exc"]
                yield item
        finally:
            if not sub_task.done():
                sub_task.cancel()
                try:
                    await sub_task
                except asyncio.CancelledError:
                    pass

        if turn_error is not None:
            raise turn_error

        final_text = "".join(text_parts).strip()
        if not final_text:
            fallback_txt = done_payload.get("display_text") or done_payload.get("content") or ""
            if isinstance(fallback_txt, str):
                final_text = fallback_txt.strip()

        # 4. Download full-res original images via GET /fs/raw/{*path}
        images: list[dict[str, Any]] = []
        presentation_images: list[dict[str, Any]] = []
        for vm_path in image_paths:
            raw_bytes, mime = await noise.fetch_raw(vm_path, timeout=45.0)
            w, h = image_dimensions(raw_bytes)
            if w == 0 or h == 0:
                continue
            images.append({
                "src": vm_path,
                "mimeType": mime,
                "width": w,
                "height": h,
                "quality": "original",
                "base64": base64.b64encode(raw_bytes).decode("ascii"),
            })
            presentation_images.append({"path": vm_path, "variants": {"original": vm_path}})

        if create_image and not images:
            raise NoiseTransportError(
                f"Muse completed without returning any image (reply: {final_text[:200]})",
                status=502,
            )

        yield {
            "done": True,
            "data": {
                "sessionId": stream_ack_sid,
                "messageId": assistant_msg_id or stream_msg_id,
                "model": done_payload.get("model") or "Muse Spark",
                "text": final_text,
                "presentationImages": presentation_images,
                "images": images,
            },
        }


_noise_manager: NoiseClientManager | None = None


def get_noise_manager() -> NoiseClientManager:
    global _noise_manager
    if _noise_manager is None:
        from server.services.bridge_client import get_bridge_client

        _noise_manager = NoiseClientManager(get_bridge_client())
    return _noise_manager
