import asyncio
from datetime import datetime, timezone
import os
import sqlite3
import tempfile
import grpc
import httpx
import pytest

import database
import main


@pytest.fixture
def isolated_db_a(monkeypatch):
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    monkeypatch.setattr(database, "DB_PATH", path)
    database.init_db()
    yield path
    if os.path.exists(path):
        os.remove(path)


@pytest.mark.asyncio
async def test_6_rest_timeout_returns_504_without_fake_success(isolated_db_a, monkeypatch):
    RealAsyncClient = httpx.AsyncClient

    class TimeoutClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def get(self, *args, **kwargs):
            raise httpx.TimeoutException("Simulated timeout to App B")

    monkeypatch.setattr(httpx, "AsyncClient", TimeoutClient)

    transport = httpx.ASGITransport(app=main.app)
    async with RealAsyncClient(transport=transport, base_url="http://test") as client:
        res = await client.get("/v1/categories")

    assert res.status_code == 504
    assert "Timeout" in res.json()["detail"]


@pytest.mark.asyncio
async def test_7_grpc_deadline_exceeded_returns_504(isolated_db_a, monkeypatch):
    class FakeStub:
        def __init__(self, channel):
            pass

        async def CheckServiceEligibility(self, req, timeout=None):
            raise grpc.aio.AioRpcError(
                grpc.StatusCode.DEADLINE_EXCEEDED, None, None, "Deadline exceeded"
            )

    class FakeChannel:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

    monkeypatch.setattr(main.eligibility_pb2_grpc, "EligibilityServiceStub", FakeStub)
    monkeypatch.setattr(grpc.aio, "insecure_channel", lambda target: FakeChannel())

    transport = httpx.ASGITransport(app=main.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        res = await client.post(
            "/v1/complaints",
            json={
                "reporter_name": "Dinda",
                "category_code": "AC-COOL",
                "location": "Ruang 202",
                "description": "AC mati total",
                "priority": "HIGH",
            },
        )

    assert res.status_code == 504
    assert "Deadline Exceeded" in res.json()["detail"]


def test_8_idempotency_unique_event_constraint(isolated_db_a):
    now_iso = datetime.now(timezone.utc).isoformat()
    conn = database.get_connection()
    with conn:
        conn.execute(
            """
            INSERT INTO ticket_timeline
            (ticket_id, event_id, status, note, aggregate_version, occurred_at)
            VALUES ('TKT-IDEMP', 'EVT-UNIK-001', 'ASSIGNED', 'Pertama', 1, ?)
            """,
            (now_iso,),
        )

    with pytest.raises(sqlite3.IntegrityError):
        with conn:
            conn.execute(
                """
                INSERT INTO ticket_timeline
                (ticket_id, event_id, status, note, aggregate_version, occurred_at)
                VALUES ('TKT-IDEMP', 'EVT-UNIK-001', 'ASSIGNED', 'Duplikat', 1, ?)
                """,
                (now_iso,),
            )
    conn.close()


@pytest.mark.asyncio
async def test_9_real_broker_e2e_rabbitmq_and_kafka():
    """Uji integrasi nyata: HTTP A -> gRPC B -> RabbitMQ -> Worker B -> Kafka -> Read Model A."""
    async with httpx.AsyncClient(base_url="http://localhost:8001", timeout=5.0) as client:
        create_res = await client.post(
            "/v1/complaints",
            json={
                "reporter_name": "Automated E2E Test",
                "category_code": "NET-WIFI",
                "location": "Perpustakaan Lt. 2",
                "description": "Wi-Fi kampus terputus saat ujian",
                "priority": "MEDIUM",
            },
        )
        assert create_res.status_code == 202
        ticket_id = create_res.json()["transaction_id"]

        final_status = "PENDING"
        for _ in range(15):
            await asyncio.sleep(1)
            detail_res = await client.get(f"/v1/complaints/{ticket_id}")
            assert detail_res.status_code == 200
            final_status = detail_res.json()["ticket"]["status"]
            if final_status == "ASSIGNED":
                break

        assert final_status == "ASSIGNED"