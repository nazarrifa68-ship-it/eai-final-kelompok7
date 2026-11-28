from datetime import datetime, timezone
import os
import sqlite3
import tempfile
import uuid
import grpc
import httpx
import pytest

import database
import eligibility_pb2
import main


@pytest.fixture
def isolated_db_b(monkeypatch):
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    monkeypatch.setattr(database, "DB_PATH", path)
    database.init_db()
    main.ensure_dlq_table()
    yield path
    if os.path.exists(path):
        os.remove(path)


@pytest.mark.asyncio
async def test_1_rest_service_categories_returns_seed_data(isolated_db_b):
    transport = httpx.ASGITransport(app=main.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        res = await client.get(
            "/v1/service-categories",
            headers={"X-Service-Token": main.SERVICE_TOKEN},
        )
    assert res.status_code == 200
    body = res.json()
    assert body["total"] == 12
    assert any(item["code"] == "AC-COOL" for item in body["items"])


@pytest.mark.asyncio
async def test_2_unauthorized_operator_rejected(isolated_db_b):
    transport = httpx.ASGITransport(app=main.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        res_no_token = await client.get("/v1/work-orders")
        res_wrong_token = await client.post(
            "/v1/operator/worker/pause",
            headers={"X-Operator-Token": "token-ngasal"},
        )
    assert res_no_token.status_code == 401
    assert res_wrong_token.status_code == 401


@pytest.mark.asyncio
async def test_3_grpc_eligibility_logic(isolated_db_b):
    servicer = main.EligibilityServicer()

    # Kategori tersedia
    res_ok = await servicer.CheckServiceEligibility(
        eligibility_pb2.EligibilityRequest(
            correlation_id="CORR-TEST-1",
            category_code="AC-COOL",
            location="Ruang 301",
            priority="HIGH",
        ),
        None,
    )
    assert res_ok.eligible is True
    assert res_ok.available_technicians == 3

    # Kategori dengan 0 teknisi (SEC-CTV) harus ditolak
    res_full = await servicer.CheckServiceEligibility(
        eligibility_pb2.EligibilityRequest(
            correlation_id="CORR-TEST-2",
            category_code="SEC-CTV",
            location="Lobby",
            priority="MEDIUM",
        ),
        None,
    )
    assert res_full.eligible is False
    assert res_full.available_technicians == 0


@pytest.mark.asyncio
async def test_4_operator_pause_and_resume_worker(isolated_db_b):
    transport = httpx.ASGITransport(app=main.app)
    headers = {"X-Operator-Token": main.OPERATOR_TOKEN}
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        res_pause = await client.post("/v1/operator/worker/pause", headers=headers)
        assert res_pause.status_code == 200
        assert res_pause.json()["worker_state"] == "PAUSED"

        res_resume = await client.post("/v1/operator/worker/resume", headers=headers)
        assert res_resume.status_code == 200
        assert res_resume.json()["worker_state"] == "RUNNING"


@pytest.mark.asyncio
async def test_5_status_update_increments_version_and_writes_outbox(isolated_db_b):
    now_iso = datetime.now(timezone.utc).isoformat()
    conn = database.get_connection()
    with conn:
        conn.execute(
            """
            INSERT INTO work_orders
            (ticket_id, correlation_id, reporter_name, category_code, location,
             description, priority, status, assigned_technician, aggregate_version, updated_at)
            VALUES ('TKT-UNIT01', 'CORR-UNIT01', 'Kevin', 'AC-COOL', 'Lab 1',
                    'AC bocor', 'HIGH', 'ASSIGNED', 'Teknisi Tim HVAC #1', 1, ?)
            """,
            (now_iso,),
        )
    conn.close()

    transport = httpx.ASGITransport(app=main.app)
    headers = {"X-Operator-Token": main.OPERATOR_TOKEN}
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        res = await client.post(
            "/v1/work-orders/TKT-UNIT01/status",
            headers=headers,
            json={"status": "COMPLETED", "note": "Selesai diperbaiki"},
        )
    assert res.status_code == 200
    assert res.json()["aggregate_version"] == 2

    conn = database.get_connection()
    cur = conn.cursor()
    cur.execute("SELECT * FROM outbox_events WHERE transaction_id = 'TKT-UNIT01'")
    outbox = cur.fetchone()
    conn.close()
    assert outbox is not None
    assert outbox["aggregate_version"] == 2