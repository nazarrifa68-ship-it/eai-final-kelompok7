import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import json
import os
import uuid
import aio_pika
from aiokafka import AIOKafkaProducer
from fastapi import FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import grpc
from pydantic import BaseModel, Field

from database import get_connection, init_db
import eligibility_pb2
import eligibility_pb2_grpc

SERVICE_TOKEN = os.getenv("SERVICE_TOKEN", "rahasia-antar-layanan-kelompok7")
OPERATOR_TOKEN = os.getenv("OPERATOR_TOKEN", "operator-bengkel-kelompok7")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

QUEUE_NAME = "assign_technician_queue"
DLQ_NAME = "assign_technician_dlq"
KAFKA_TOPIC = "ticket.status.changed"

# Kontrol Pause / Resume Worker B untuk demonstrasi antrean
worker_running_event = asyncio.Event()
worker_running_event.set()


class StatusUpdateRequest(BaseModel):
    status: str = Field(..., pattern="^(IN_PROGRESS|COMPLETED)$")
    note: str = Field(default="Status diperbarui oleh operator bengkel.", max_length=300)


def verify_operator(x_operator_token: str | None) -> None:
    if not x_operator_token or x_operator_token != OPERATOR_TOKEN:
        raise HTTPException(
            status_code=401,
            detail="Akses ditolak: Token operator tidak valid atau tidak disertakan.",
        )


def ensure_dlq_table() -> None:
    conn = get_connection()
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dead_letter_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            message_id TEXT,
            transaction_id TEXT,
            reason TEXT NOT NULL,
            raw_payload TEXT NOT NULL,
            failed_at TEXT NOT NULL
        )
    """)
    conn.commit()
    conn.close()


class EligibilityServicer(eligibility_pb2_grpc.EligibilityServiceServicer):
    async def CheckServiceEligibility(self, request, context):
        conn = get_connection()
        cur = conn.cursor()
        cur.execute(
            "SELECT * FROM service_categories WHERE code = ?",
            (request.category_code,),
        )
        row = cur.fetchone()
        conn.close()

        now_iso = datetime.now(timezone.utc).isoformat()

        if not row:
            return eligibility_pb2.EligibilityResponse(
                eligible=False,
                reason=f"Kategori '{request.category_code}' tidak terdaftar di Bengkel.",
                available_technicians=0,
                checked_at=now_iso,
            )

        if row["is_active"] == 0:
            return eligibility_pb2.EligibilityResponse(
                eligible=False,
                reason=f"Layanan '{row['name']}' sedang ditutup sementara.",
                available_technicians=0,
                checked_at=now_iso,
            )

        if row["available_technicians"] <= 0:
            return eligibility_pb2.EligibilityResponse(
                eligible=False,
                reason=f"Semua teknisi untuk '{row['name']}' sedang penuh (0 tersedia).",
                available_technicians=0,
                checked_at=now_iso,
            )

        return eligibility_pb2.EligibilityResponse(
            eligible=True,
            reason=f"Tersedia {row['available_technicians']} teknisi dari {row['unit_name']}.",
            available_technicians=row["available_technicians"],
            checked_at=now_iso,
        )


async def send_to_dlq(
    channel: aio_pika.abc.AbstractChannel,
    message_id: str,
    transaction_id: str,
    reason: str,
    raw_body: str,
) -> None:
    now_iso = datetime.now(timezone.utc).isoformat()
    dlq_payload = json.dumps(
        {
            "message_id": message_id,
            "transaction_id": transaction_id,
            "reason": reason,
            "failed_at": now_iso,
            "original_payload": raw_body,
        }
    )
    await channel.default_exchange.publish(
        aio_pika.Message(
            body=dlq_payload.encode("utf-8"),
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        ),
        routing_key=DLQ_NAME,
    )
    conn = get_connection()
    with conn:
        conn.execute(
            """
            INSERT INTO dead_letter_logs (message_id, transaction_id, reason, raw_payload, failed_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (message_id, transaction_id, reason, raw_body, now_iso),
        )
    conn.close()


async def rabbitmq_worker_loop() -> None:
    """Worker B yang membaca antrean AssignTechnician dari RabbitMQ."""
    while True:
        try:
            connection = await aio_pika.connect_robust(RABBITMQ_URL)
            async with connection:
                channel = await connection.channel()
                await channel.set_qos(prefetch_count=1)
                queue = await channel.declare_queue(QUEUE_NAME, durable=True)
                await channel.declare_queue(DLQ_NAME, durable=True)

                async with queue.iterator() as queue_iter:
                    async for message in queue_iter:
                        # Jika operator menekan tombol Pause, worker berhenti di sini sampai Resume
                        await worker_running_event.wait()

                        raw_body = message.body.decode("utf-8", errors="replace")
                        try:
                            payload = json.loads(raw_body)
                            message_id = payload["message_id"]
                            transaction_id = payload["transaction_id"]
                            correlation_id = payload["correlation_id"]
                            data = payload["data"]
                            ticket_id = data["ticket_id"]
                            category_code = data["category_code"]
                        except Exception as parse_err:
                            # Kontrak tidak valid -> pindahkan ke DLQ sebelum ACK pesan asal
                            await send_to_dlq(
                                channel,
                                "UNKNOWN",
                                "UNKNOWN",
                                f"Kontrak pesan tidak valid: {parse_err}",
                                raw_body,
                            )
                            await message.ack()
                            continue

                        # Simulasi pesan invalid untuk kebutuhan demo kegagalan
                        if "SIMULATE_INVALID" in data.get("description", ""):
                            await send_to_dlq(
                                channel,
                                message_id,
                                transaction_id,
                                "Validasi bisnis gagal: Format deskripsi ditolak (SIMULATE_INVALID).",
                                raw_body,
                            )
                            await message.ack()
                            continue

                        now_iso = datetime.now(timezone.utc).isoformat()
                        conn = get_connection()
                        try:
                            with conn:
                                # 1. Cek Inbox untuk mencegah duplikasi pesan
                                cur = conn.cursor()
                                cur.execute(
                                    "SELECT 1 FROM inbox_messages WHERE message_id = ?",
                                    (message_id,),
                                )
                                if cur.fetchone():
                                    # Sudah pernah diproses -> idempotent ACK
                                    pass
                                else:
                                    # 2. Validasi ulang ketersediaan teknisi dalam transaksi lokal
                                    cur.execute(
                                        "SELECT * FROM service_categories WHERE code = ?",
                                        (category_code,),
                                    )
                                    cat = cur.fetchone()

                                    if cat and cat["is_active"] == 1 and cat["available_technicians"] > 0:
                                        new_status = "ASSIGNED"
                                        assigned_tech = f"Teknisi {cat['unit_name']} #1"
                                        note = f"Tiket diterima Bengkel dan ditugaskan ke {assigned_tech}."
                                        conn.execute(
                                            """
                                            UPDATE service_categories
                                            SET available_technicians = available_technicians - 1
                                            WHERE code = ?
                                            """,
                                            (category_code,),
                                        )
                                    else:
                                        new_status = "REJECTED"
                                        assigned_tech = None
                                        note = "Penugasan ditolak: Teknisi habis saat transaksi diproses."

                                    # 3. Simpan Work Order + Inbox + Outbox Event Kafka dalam 1 transaksi
                                    conn.execute(
                                        """
                                        INSERT INTO work_orders
                                        (ticket_id, correlation_id, reporter_name, category_code, location,
                                         description, priority, status, assigned_technician,
                                         aggregate_version, updated_at)
                                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
                                        """,
                                        (
                                            ticket_id,
                                            correlation_id,
                                            data["reporter_name"],
                                            category_code,
                                            data["location"],
                                            data["description"],
                                            data["priority"],
                                            new_status,
                                            assigned_tech,
                                            now_iso,
                                        ),
                                    )
                                    conn.execute(
                                        "INSERT INTO inbox_messages (message_id, processed_at) VALUES (?, ?)",
                                        (message_id, now_iso),
                                    )

                                    event_id = str(uuid.uuid4())
                                    event_payload = {
                                        "event_id": event_id,
                                        "schema_version": "1.0",
                                        "event_name": "ticket.status.changed",
                                        "transaction_id": ticket_id,
                                        "correlation_id": correlation_id,
                                        "aggregate_version": 1,
                                        "occurred_at": now_iso,
                                        "data": {
                                            "ticket_id": ticket_id,
                                            "status": new_status,
                                            "assigned_technician": assigned_tech,
                                            "note": note,
                                        },
                                    }
                                    conn.execute(
                                        """
                                        INSERT INTO outbox_events
                                        (event_id, transaction_id, correlation_id, aggregate_version,
                                         payload, status, created_at)
                                        VALUES (?, ?, ?, 1, ?, 'PENDING', ?)
                                        """,
                                        (
                                            event_id,
                                            ticket_id,
                                            correlation_id,
                                            json.dumps(event_payload),
                                            now_iso,
                                        ),
                                    )
                        finally:
                            conn.close()

                        # ACK ke RabbitMQ hanya setelah transaksi database commit
                        await message.ack()
        except asyncio.CancelledError:
            break
        except Exception as err:
            print(f"[App-B Worker] Koneksi RabbitMQ terganggu, mencoba ulang: {err}")
            await asyncio.sleep(3)


async def kafka_outbox_dispatcher_loop() -> None:
    """Dispatcher B yang mengirim event status dari Outbox B ke Kafka."""
    while True:
        producer = None
        try:
            producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
            await producer.start()
            while True:
                conn = get_connection()
                cur = conn.cursor()
                cur.execute(
                    "SELECT * FROM outbox_events WHERE status = 'PENDING' ORDER BY created_at ASC LIMIT 20"
                )
                rows = cur.fetchall()
                conn.close()

                for row in rows:
                    try:
                        await producer.send_and_wait(
                            KAFKA_TOPIC,
                            key=row["transaction_id"].encode("utf-8"),
                            value=row["payload"].encode("utf-8"),
                        )
                        conn_upd = get_connection()
                        with conn_upd:
                            conn_upd.execute(
                                "UPDATE outbox_events SET status = 'SENT' WHERE event_id = ?",
                                (row["event_id"],),
                            )
                        conn_upd.close()
                    except Exception as send_err:
                        print(f"[App-B Kafka Dispatcher] Gagal kirim event {row['event_id']}: {send_err}")
                        await asyncio.sleep(2)

                await asyncio.sleep(1)
        except asyncio.CancelledError:
            break
        except Exception as err:
            print(f"[App-B Kafka Dispatcher] Koneksi Kafka belum siap, mencoba ulang: {err}")
            await asyncio.sleep(3)
        finally:
            if producer:
                try:
                    await producer.stop()
                except Exception:
                    pass


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    ensure_dlq_table()

    grpc_server = grpc.aio.server()
    eligibility_pb2_grpc.add_EligibilityServiceServicer_to_server(
        EligibilityServicer(), grpc_server
    )
    grpc_server.add_insecure_port("[::]:50051")
    await grpc_server.start()

    worker_task = asyncio.create_task(rabbitmq_worker_loop())
    dispatcher_task = asyncio.create_task(kafka_outbox_dispatcher_loop())

    yield

    worker_task.cancel()
    dispatcher_task.cancel()
    await grpc_server.stop(grace=2)


app = FastAPI(
    title="Aplikasi B - Penugasan Teknisi (Bengkel Kampus)",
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
    return {
        "status": "ok",
        "service": "app-b",
        "worker_state": "RUNNING" if worker_running_event.is_set() else "PAUSED",
    }


@app.get("/v1/service-categories")
def get_service_categories(x_service_token: str | None = Header(default=None)):
    if not x_service_token or x_service_token != SERVICE_TOKEN:
        raise HTTPException(status_code=403, detail="Service token tidak valid")

    conn = get_connection()
    cur = conn.cursor()
    cur.execute("SELECT * FROM service_categories ORDER BY code ASC")
    rows = [dict(row) for row in cur.fetchall()]
    conn.close()
    return {"items": rows, "total": len(rows)}


@app.get("/v1/work-orders")
def list_work_orders(x_operator_token: str | None = Header(default=None)):
    verify_operator(x_operator_token)
    conn = get_connection()
    cur = conn.cursor()
    cur.execute("SELECT * FROM work_orders ORDER BY updated_at DESC")
    rows = [dict(row) for row in cur.fetchall()]
    conn.close()
    return {"items": rows, "total": len(rows)}


@app.post("/v1/work-orders/{ticket_id}/status")
def update_work_order_status(
    ticket_id: str,
    body: StatusUpdateRequest,
    x_operator_token: str | None = Header(default=None),
):
    verify_operator(x_operator_token)
    now_iso = datetime.now(timezone.utc).isoformat()
    conn = get_connection()
    cur = conn.cursor()
    cur.execute("SELECT * FROM work_orders WHERE ticket_id = ?", (ticket_id,))
    wo = cur.fetchone()
    if not wo:
        conn.close()
        raise HTTPException(status_code=404, detail="Work order tidak ditemukan.")

    new_version = wo["aggregate_version"] + 1
    event_id = str(uuid.uuid4())
    event_payload = {
        "event_id": event_id,
        "schema_version": "1.0",
        "event_name": "ticket.status.changed",
        "transaction_id": ticket_id,
        "correlation_id": wo["correlation_id"],
        "aggregate_version": new_version,
        "occurred_at": now_iso,
        "data": {
            "ticket_id": ticket_id,
            "status": body.status,
            "assigned_technician": wo["assigned_technician"],
            "note": body.note,
        },
    }

    try:
        with conn:
            conn.execute(
                """
                UPDATE work_orders
                SET status = ?, aggregate_version = ?, updated_at = ?
                WHERE ticket_id = ?
                """,
                (body.status, new_version, now_iso, ticket_id),
            )
            # Kembalikan kuota teknisi jika pekerjaan selesai
            if body.status == "COMPLETED" and wo["status"] != "COMPLETED":
                conn.execute(
                    """
                    UPDATE service_categories
                    SET available_technicians = available_technicians + 1
                    WHERE code = ?
                    """,
                    (wo["category_code"],),
                )
            conn.execute(
                """
                INSERT INTO outbox_events
                (event_id, transaction_id, correlation_id, aggregate_version, payload, status, created_at)
                VALUES (?, ?, ?, ?, ?, 'PENDING', ?)
                """,
                (
                    event_id,
                    ticket_id,
                    wo["correlation_id"],
                    new_version,
                    json.dumps(event_payload),
                    now_iso,
                ),
            )
    finally:
        conn.close()

    return {
        "message": f"Status tiket {ticket_id} diperbarui menjadi {body.status}.",
        "ticket_id": ticket_id,
        "status": body.status,
        "aggregate_version": new_version,
        "event_id": event_id,
    }


@app.get("/v1/operator/worker/status")
def get_worker_status(x_operator_token: str | None = Header(default=None)):
    verify_operator(x_operator_token)
    return {"worker_state": "RUNNING" if worker_running_event.is_set() else "PAUSED"}


@app.post("/v1/operator/worker/pause")
def pause_worker(x_operator_token: str | None = Header(default=None)):
    verify_operator(x_operator_token)
    worker_running_event.clear()
    return {
        "message": "Worker B dijeda (PAUSED). API B tetap aktif, pesan masuk akan mengantre di RabbitMQ.",
        "worker_state": "PAUSED",
    }


@app.post("/v1/operator/worker/resume")
def resume_worker(x_operator_token: str | None = Header(default=None)):
    verify_operator(x_operator_token)
    worker_running_event.set()
    return {
        "message": "Worker B dilanjutkan (RUNNING). Antrean RabbitMQ mulai diproses.",
        "worker_state": "RUNNING",
    }


@app.get("/v1/operator/dead-letters")
def list_dead_letters(x_operator_token: str | None = Header(default=None)):
    verify_operator(x_operator_token)
    conn = get_connection()
    cur = conn.cursor()
    cur.execute("SELECT * FROM dead_letter_logs ORDER BY failed_at DESC")
    rows = [dict(row) for row in cur.fetchall()]
    conn.close()
    return {"items": rows, "total": len(rows)}