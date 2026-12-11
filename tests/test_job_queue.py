"""Tests for concurrent image queueing, batch APIs, and WorkerController on Muse Kit."""
import asyncio
import base64
import json

from fastapi.testclient import TestClient

from server.db import crud
from server.db.schema import close_db, init_db
from server.main import app
from server.services import asset_store as asset_store_mod
from server.services.bridge_client import BridgeClient, get_bridge_client
from server.worker.processor import WorkerController


class MultiFakeMuseWS:
    def __init__(self, bridge: BridgeClient, delay_s: float = 0.03):
        self.bridge = bridge
        self.delay_s = delay_s
        self.sent: list[dict] = []
        self.in_flight = 0
        self.max_in_flight = 0

    async def send(self, raw: str):
        msg = json.loads(raw)
        self.sent.append(msg)
        method = msg.get("method")
        req_id = msg.get("id")

        if method == "run_turn":
            params = msg.get("params") or {}
            self.in_flight += 1
            self.max_in_flight = max(self.max_in_flight, self.in_flight)
            w_m1 = (1600 - 1).to_bytes(3, "little")
            h_m1 = (900 - 1).to_bytes(3, "little")
            fake_webp = b"RIFF\x1e\x00\x00\x00WEBPVP8X\x0a\x00\x00\x00\x00\x00\x00\x00" + w_m1 + h_m1

            async def _finish():
                try:
                    await asyncio.sleep(self.delay_s)
                    self.bridge.resolve_callback({
                        "id": req_id,
                        "done": True,
                        "status": 200,
                        "data": {
                            "sessionId": params.get("sessionId") or f"ms_{req_id[:8]}",
                            "text": "ok",
                            "images": [{
                                "src": f"blob:https://muse.ai/{req_id}",
                                "mimeType": "image/webp",
                                "base64": base64.b64encode(fake_webp).decode(),
                            }],
                        },
                    })
                finally:
                    self.in_flight -= 1

            asyncio.get_running_loop().create_task(_finish())

        elif method == "delete_side_chat":
            asyncio.get_running_loop().call_soon(
                self.bridge.resolve_callback,
                {"id": req_id, "status": 200, "data": {"ok": True}},
            )


async def test_concurrent_image_streams_distribute_across_profiles(monkeypatch):
    monkeypatch.setattr("server.services.bridge_client.IMAGE_MIN_INTERVAL_S", 0.01)
    client = BridgeClient()
    ws1 = MultiFakeMuseWS(client, delay_s=0.04)
    ws2 = MultiFakeMuseWS(client, delay_s=0.04)
    client.set_extension(ws1)
    client.set_extension(ws2)
    await client.handle_message({"type": "extension_ready", "profileId": "p1", "authenticated": True, "cookies": [{"name": "hatch_sess", "value": "a"}]}, ws1)
    await client.handle_message({"type": "extension_ready", "profileId": "p2", "authenticated": True, "cookies": [{"name": "hatch_sess", "value": "b"}]}, ws2)

    async def run_one(idx: int):
        res = []
        async for item in client.stream_command({"prompt": f"img {idx}"}, method="run_turn", rate_kind="image"):
            res.append(item)
        return res[-1]

    results = await asyncio.gather(*(run_one(i) for i in range(4)))
    assert all(r["done"] and r["status"] == 200 for r in results)
    assert len(ws1.sent) == 2
    assert len(ws2.sent) == 2
    assert ws1.max_in_flight == 1
    assert ws2.max_in_flight == 1


def test_batch_enqueue_and_idempotency(tmp_path, monkeypatch):
    monkeypatch.setattr(asset_store_mod, "_asset_store", asset_store_mod.AssetStore(assets_dir=tmp_path / "assets"))
    with TestClient(app) as client:
        r = client.post("/api/jobs/batch", json={
            "idempotency_key": "muse-batch-1",
            "aspect_ratio": "9:16",
            "prompts": ["forest", "ocean"],
        })
        assert r.status_code == 200
        b = r.json()
        assert b["created_count"] == 2
        batch_id = b["batch_id"]

        r2 = client.post("/api/jobs/batch", json={
            "batch_id": batch_id,
            "idempotency_key": "muse-batch-1",
            "aspect_ratio": "9:16",
            "prompts": ["forest", "ocean"],
        })
        assert r2.status_code == 200
        assert r2.json()["created_count"] == 0
        assert r2.json()["deduplicated_count"] == 2

        st = client.get(f"/api/jobs/batch-status?batch_id={batch_id}").json()
        assert st["pending"] == 2
        assert st["done"] is False

        cb = client.post(f"/api/jobs/batch-cancel?batch_id={batch_id}").json()
        assert cb["cancelled_count"] == 2


async def test_worker_processes_batch_jobs(tmp_path, monkeypatch):
    monkeypatch.setattr(asset_store_mod, "_asset_store", asset_store_mod.AssetStore(assets_dir=tmp_path / "assets"))
    monkeypatch.setattr("server.services.bridge_client.IMAGE_MIN_INTERVAL_S", 0.01)
    monkeypatch.setattr("server.worker.processor.QUEUE_POLL_INTERVAL_S", 0.05)

    await init_db()
    bridge = get_bridge_client()
    ws = MultiFakeMuseWS(bridge, delay_s=0.02)
    bridge.set_extension(ws)
    await bridge.handle_message({"type": "extension_ready", "profileId": "w-p1", "authenticated": True}, ws)
    try:
        j1, _ = await crud.create_job(
            job_type="GENERATE_IMAGE",
            payload={"prompt": "forest", "thread_mode": "ephemeral"},
            batch_id="batch-w1",
        )
        j2, _ = await crud.create_job(
            job_type="GENERATE_IMAGE",
            payload={"prompt": "ocean", "thread_mode": "ephemeral"},
            batch_id="batch-w1",
        )

        worker = WorkerController()
        wt = asyncio.create_task(worker.start())
        for _ in range(60):
            r1 = await crud.get_job(j1["id"])
            r2 = await crud.get_job(j2["id"])
            if r1["status"] == "COMPLETED" and r2["status"] == "COMPLETED":
                break
            await asyncio.sleep(0.05)
        worker.request_shutdown()
        await worker.drain(timeout=3.0)
        wt.cancel()
        try:
            await wt
        except asyncio.CancelledError:
            pass

        for jid in (j1["id"], j2["id"]):
            done_row = await crud.get_job(jid)
            assert done_row["status"] == "COMPLETED"
            res = json.loads(done_row["result_json"])
            assert res["remote_deleted"] is True
            assert len(res["assets"]) == 1
    finally:
        bridge.clear_extension(ws)
        await close_db()
