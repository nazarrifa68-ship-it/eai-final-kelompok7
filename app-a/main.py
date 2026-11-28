import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import json
import os
import sqlite3
import uuid
import aio_pika
from aiokafka import AIOKafkaConsumer
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import grpc
import httpx
from pydantic import BaseModel, Field

from database import get_connection, init_db
import eligibility_pb2
import eligibility_pb2_grpc

APP_B_BASE_URL = os.getenv("APP_B_BASE_URL", "http://app-b:8002")
APP_B_GRPC_TARGET = os.getenv("APP_B_GRPC_TARGET", "app-b:50051")
SERVICE_TOKEN = os.getenv("SERVICE_TOKEN", "rahasia-antar-layanan-kelompok7")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

QUEUE_NAME = "assign_technician_queue"
KAFKA_TOPIC = "ticket.status.changed"
MAX_OUTBOX_RETRIES = 3


class ComplaintCreate(BaseModel):
    reporter_name: str = Field(..., min_length=2, max_length=100)
    category_code: str = Field(..., min_length=2, max_length=30)
    location: str = Field(..., min_length=2, max_length=100)
    description: str = Field(..., min_length=5, max_length=500)
    priority: str = Field(default="MEDIUM", pattern="^(LOW|MEDIUM|HIGH)$")


async def rabbitmq_outbox_dispatcher_loop() -> None:
    """Dispatcher A yang mengirim command dari Outbox A ke RabbitMQ dengan publisher confirm."""
    while True:
        try:
            connection = await aio_pika.connect_robust(RABBITMQ_URL)
            async with connection:
                channel = await connection.channel(publisher_confirms=True)
                await channel.declare_queue(QUEUE_NAME, durable=True)

                while True:
                    conn = get_connection()
                    cur = conn.cursor()
                    cur.execute(
                        """
                        SELECT * FROM outbox_commands
                        WHERE status = 'PENDING' AND retry_count < ?
                        ORDER BY created_at ASC LIMIT 20
                        """,
                        (MAX_OUTBOX_RETRIES,),
                    )
                    rows = cur.fetchall()
                    conn.close()

                    for row in rows:
                        try:
                            await channel.default_exchange.publish(
                                aio_pika.Message(
                                    body=row["payload"].encode("utf-8"),
                                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                                    message_id=row["message_id"],
                                    correlation_id=row["correlation_id"],
                                ),
                                routing_key=QUEUE_NAME,
                            )
                            conn_upd = get_connection()
                            with conn_upd:
                                conn_upd.execute(
                                    "UPDATE outbox_commands SET status = 'SENT' WHERE message_id = ?",
                                    (row["message_id"],),
                                )
                            conn_upd.close()
                        except Exception as pub_err:
                            new_retry = row["retry_count"] + 1
                            new_status = "FAILED" if new_retry >= MAX_OUTBOX_RETRIES else "PENDING"
                            conn_upd = get_connection()
                            with conn_upd:
                                conn_upd.execute(
                                    """
                                    UPDATE outbox_commands
                                    SET retry_count = ?, status = ?
                                    WHERE message_id = ?
                                    """,
                                    (new_retry, new_status, row["message_id"]),
                                )
                            conn_upd.close()
                            print(f"[App-A Outbox] Gagal publish {row['message_id']}: {pub_err}")
                            await asyncio.sleep(2)

                    await asyncio.sleep(1)
        except asyncio.CancelledError:
            break
        except Exception as err:
            print(f"[App-A Outbox] Koneksi RabbitMQ belum siap, mencoba ulang: {err}")
            await asyncio.sleep(3)


async def kafka_consumer_loop() -> None:
    """Consumer Kafka A dengan manual commit dan version guard untuk memperbarui Read Model."""
    while True:
        consumer = None
        try:
            consumer = AIOKafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                group_id="app-a-readmodel-group",
                enable_auto_commit=False,
                auto_offset_reset="earliest",
            )
            await consumer.start()
            async for msg in consumer:
                try:
                    event = json.loads(msg.value.decode("utf-8"))
                    event_id = event["event_id"]
                    ticket_id = event["transaction_id"]
                    incoming_version = int(event["aggregate_version"])
                    occurred_at = event["occurred_at"]
                    data = event["data"]
                    new_status = data["status"]
                    assigned_tech = data.get("assigned_technician")
                    note = data.get("note", "Pembaruan status dari Bengkel.")

                    conn = get_connection()
                    try:
                        with conn:
                            cur = conn.cursor()
                            # 1. Deduplikasi berdasarkan event_id
                            cur.execute(
                                "SELECT 1 FROM ticket_timeline WHERE event_id = ?",
                                (event_id,),
                            )
                            if cur.fetchone():
                                pass
                            else:
                                cur.execute(
                                    "SELECT aggregate_version, status FROM complaints WHERE ticket_id = ?",
                                    (ticket_id,),
                                )
                                current = cur.fetchone()
                                if current:
                                    curr_ver = int(current["aggregate_version"])
                                    # Version guard: event versi lama tidak boleh menimpa versi lebih baru
                                    if incoming_version < curr_ver:
                                        conn.execute(
                                            """
                                            INSERT INTO ticket_timeline
                                            (ticket_id, event_id, status, note, aggregate_version, occurred_at)
                                            VALUES (?, ?, ?, ?, ?, ?)
                                            """,
                                            (
                                                ticket_id,
                                                event_id,
                                                current["status"],
                                                f"[Ignored stale v{incoming_version}] {note}",
                                                incoming_version,
                                                occurred_at,
                                            ),
                                        )
                                    else:
                                        gap_prefix = (
                                            f"[Gap v{curr_ver}->v{incoming_version}] "
                                            if incoming_version > curr_ver + 1
                                            else ""
                                        )
                                        conn.execute(
                                            """
                                            UPDATE complaints
                                            SET status = ?, assigned_technician = ?,
                                                aggregate_version = ?, updated_at = ?
                                            WHERE ticket_id = ?
                                            """,
                                            (
                                                new_status,
                                                assigned_tech,
                                                incoming_version,
                                                occurred_at,
                                                ticket_id,
                                            ),
                                        )
                                        conn.execute(
                                            """
                                            INSERT INTO ticket_timeline
                                            (ticket_id, event_id, status, note, aggregate_version, occurred_at)
                                            VALUES (?, ?, ?, ?, ?, ?)
                                            """,
                                            (
                                                ticket_id,
                                                event_id,
                                                new_status,
                                                f"{gap_prefix}{note}",
                                                incoming_version,
                                                occurred_at,
                                            ),
                                        )
                    finally:
                        conn.close()

                    # Commit offset hanya setelah perubahan lokal tersimpan
                    await consumer.commit()
                except Exception as msg_err:
                    print(f"[App-A Kafka Consumer] Gagal memproses pesan: {msg_err}")
                    await asyncio.sleep(1)
        except asyncio.CancelledError:
            break
        except Exception as err:
            print(f"[App-A Kafka Consumer] Koneksi Kafka belum siap, mencoba ulang: {err}")
            await asyncio.sleep(3)
        finally:
            if consumer:
                try:
                    await consumer.stop()
                except Exception:
                    pass


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    outbox_task = asyncio.create_task(rabbitmq_outbox_dispatcher_loop())
    consumer_task = asyncio.create_task(kafka_consumer_loop())
    yield
    outbox_task.cancel()
    consumer_task.cancel()


app = FastAPI(
    title="Aplikasi A - Pengaduan Fasilitas (Loket Kampus)",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
def health_check():
    return {"status": "ok", "service": "app-a"}


@app.get("/v1/categories")
async def fetch_categories_from_b():
    """Meminta katalog kategori dari Aplikasi B lewat REST dengan timeout 3 detik."""
    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            response = await client.get(
                f"{APP_B_BASE_URL}/v1/service-categories",
                headers={"X-Service-Token": SERVICE_TOKEN},
            )
            response.raise_for_status()
            return response.json()
    except httpx.TimeoutException:
        raise HTTPException(
            status_code=504,
            detail="Timeout: Aplikasi B (Bengkel) terlalu lama merespons.",
        )
    except httpx.HTTPStatusError as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Aplikasi B menolak permintaan (HTTP {exc.response.status_code}).",
        )
    except httpx.RequestError:
        raise HTTPException(
            status_code=503,
            detail="Aplikasi B (Bengkel) sedang tidak tersedia / offline.",
        )


@app.post("/v1/complaints", status_code=202)
async def create_complaint(data: ComplaintCreate):
    """Mengecek kelayakan via gRPC unary ke B, lalu menyimpan tiket + outbox."""
    correlation_id = f"CORR-{uuid.uuid4().hex[:12].upper()}"
    ticket_id = f"TKT-{uuid.uuid4().hex[:8].upper()}"

    try:
        async with grpc.aio.insecure_channel(APP_B_GRPC_TARGET) as channel:
            stub = eligibility_pb2_grpc.EligibilityServiceStub(channel)
            grpc_req = eligibility_pb2.EligibilityRequest(
                correlation_id=correlation_id,
                category_code=data.category_code,
                location=data.location,
                priority=data.priority,
            )
            grpc_res = await stub.CheckServiceEligibility(grpc_req, timeout=2.0)
    except grpc.aio.AioRpcError as rpc_err:
        if rpc_err.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
            raise HTTPException(
                status_code=504,
                detail="gRPC Deadline Exceeded: Pengecekan kelayakan ke Bengkel melewati batas waktu.",
            )
        raise HTTPException(
            status_code=503,
            detail=f"gRPC Error: Layanan Bengkel tidak dapat dihubungi ({rpc_err.code().name}).",
        )

    if not grpc_res.eligible:
        raise HTTPException(
            status_code=400,
            detail=f"Pengaduan ditolak oleh pre-check Bengkel: {grpc_res.reason}",
        )

    now_iso = datetime.now(timezone.utc).isoformat()
    message_id = str(uuid.uuid4())
    command_payload = {
        "message_id": message_id,
        "schema_version": "1.0",
        "command_name": "AssignTechnician",
        "transaction_id": ticket_id,
        "correlation_id": correlation_id,
        "occurred_at": now_iso,
        "data": {
            "ticket_id": ticket_id,
            "reporter_name": data.reporter_name,
            "category_code": data.category_code,
            "location": data.location,
            "description": data.description,
            "priority": data.priority,
        },
    }

    conn = get_connection()
    try:
        with conn:
            conn.execute(
                """
                INSERT INTO complaints
                (ticket_id, correlation_id, reporter_name, category_code, location,
                 description, priority, status, assigned_technician, aggregate_version,
                 created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, 'PENDING', NULL, 1, ?, ?)
                """,
                (
                    ticket_id,
                    correlation_id,
                    data.reporter_name,
                    data.category_code,
                    data.location,
                    data.description,
                    data.priority,
                    now_iso,
                    now_iso,
                ),
            )
            conn.execute(
                """
                INSERT INTO ticket_timeline
                (ticket_id, event_id, status, note, aggregate_version, occurred_at)
                VALUES (?, ?, 'PENDING', ?, 1, ?)
                """,
                (
                    ticket_id,
                    f"init-{ticket_id}",
                    f"Laporan diterima & lolos gRPC check ({grpc_res.reason}). Menunggu antrean Bengkel.",
                    now_iso,
                ),
            )
            conn.execute(
                """
                INSERT INTO outbox_commands
                (message_id, transaction_id, correlation_id, payload, status, retry_count, created_at)
                VALUES (?, ?, ?, ?, 'PENDING', 0, ?)
                """,
                (
                    message_id,
                    ticket_id,
                    correlation_id,
                    json.dumps(command_payload),
                    now_iso,
                ),
            )
    finally:
        conn.close()

    return {
        "message": "Pengaduan berhasil dicatat dan masuk antrean penugasan.",
        "transaction_id": ticket_id,
        "correlation_id": correlation_id,
        "status": "PENDING",
        "eligibility": {
            "eligible": grpc_res.eligible,
            "reason": grpc_res.reason,
            "available_technicians": grpc_res.available_technicians,
        },
    }


@app.get("/v1/complaints")
def list_complaints():
    conn = get_connection()
    cur = conn.cursor()
    cur.execute("SELECT * FROM complaints ORDER BY created_at DESC")
    rows = [dict(row) for row in cur.fetchall()]
    conn.close()
    return {"items": rows, "total": len(rows)}


@app.get("/v1/complaints/{ticket_id}")
def get_complaint_detail(ticket_id: str):
    conn = get_connection()
    cur = conn.cursor()
    cur.execute("SELECT * FROM complaints WHERE ticket_id = ?", (ticket_id,))
    complaint = cur.fetchone()
    if not complaint:
        conn.close()
        raise HTTPException(status_code=404, detail="Tiket tidak ditemukan.")

    cur.execute(
        "SELECT * FROM ticket_timeline WHERE ticket_id = ? ORDER BY aggregate_version ASC, id ASC",
        (ticket_id,),
    )
    timeline = [dict(row) for row in cur.fetchall()]
    conn.close()
    return {"ticket": dict(complaint), "timeline": timeline}


@app.post("/v1/admin/kafka-replay")
async def run_kafka_replay():
    """Demonstrasi Kafka Replay memakai consumer group demo baru & database read model terpisah."""
    demo_group_id = f"demo-replay-group-{uuid.uuid4().hex[:6]}"
    replay_db_path = "/data/replay_demo.db"
    if os.path.exists(replay_db_path):
        os.remove(replay_db_path)

    replay_conn = sqlite3.connect(replay_db_path)
    replay_conn.row_factory = sqlite3.Row
    replay_conn.execute("""
        CREATE TABLE replay_tickets (
            ticket_id TEXT PRIMARY KEY,
            correlation_id TEXT,
            latest_status TEXT,
            assigned_technician TEXT,
            aggregate_version INTEGER,
            last_event_id TEXT,
            updated_at TEXT
        )
    """)
    replay_conn.commit()

    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=demo_group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    replayed_events = 0
    try:
        batch = await consumer.getmany(timeout_ms=2500, max_records=200)
        for _, messages in batch.items():
            for msg in messages:
                ev = json.loads(msg.value.decode("utf-8"))
                replayed_events += 1
                with replay_conn:
                    replay_conn.execute(
                        """
                        INSERT INTO replay_tickets
                        (ticket_id, correlation_id, latest_status, assigned_technician,
                         aggregate_version, last_event_id, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(ticket_id) DO UPDATE SET
                            latest_status = excluded.latest_status,
                            assigned_technician = excluded.assigned_technician,
                            aggregate_version = excluded.aggregate_version,
                            last_event_id = excluded.last_event_id,
                            updated_at = excluded.updated_at
                        WHERE excluded.aggregate_version >= replay_tickets.aggregate_version
                        """,
                        (
                            ev["transaction_id"],
                            ev["correlation_id"],
                            ev["data"]["status"],
                            ev["data"].get("assigned_technician"),
                            int(ev["aggregate_version"]),
                            ev["event_id"],
                            ev["occurred_at"],
                        ),
                    )
        await consumer.commit()
    finally:
        await consumer.stop()

    cur = replay_conn.cursor()
    cur.execute("SELECT * FROM replay_tickets ORDER BY updated_at DESC")
    reconstructed = [dict(r) for r in cur.fetchall()]
    replay_conn.close()

    return {
        "message": "Kafka replay selesai tanpa menggandakan transaksi bisnis.",
        "consumer_group_used": demo_group_id,
        "separate_read_model_db": replay_db_path,
        "total_events_replayed": replayed_events,
        "reconstructed_tickets": reconstructed,
    }