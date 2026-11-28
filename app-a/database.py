import os
import sqlite3

DB_PATH = os.getenv("APP_A_DB_PATH", "/data/app_a.db")


def get_connection() -> sqlite3.Connection:
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    conn = get_connection()
    cur = conn.cursor()

    # Tabel tiket pengaduan milik Aplikasi A (Read Model)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS complaints (
            ticket_id TEXT PRIMARY KEY,
            correlation_id TEXT NOT NULL,
            reporter_name TEXT NOT NULL,
            category_code TEXT NOT NULL,
            location TEXT NOT NULL,
            description TEXT NOT NULL,
            priority TEXT NOT NULL,
            status TEXT NOT NULL,
            assigned_technician TEXT,
            aggregate_version INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
    """)

    # Tabel riwayat perubahan status (Timeline) dengan event_id unik anti-duplikat
    cur.execute("""
        CREATE TABLE IF NOT EXISTS ticket_timeline (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ticket_id TEXT NOT NULL,
            event_id TEXT UNIQUE NOT NULL,
            status TEXT NOT NULL,
            note TEXT NOT NULL,
            aggregate_version INTEGER NOT NULL,
            occurred_at TEXT NOT NULL
        )
    """)

    # Tabel Outbox untuk menyimpan command RabbitMQ sebelum dikirim kurir
    cur.execute("""
        CREATE TABLE IF NOT EXISTS outbox_commands (
            message_id TEXT PRIMARY KEY,
            transaction_id TEXT NOT NULL,
            correlation_id TEXT NOT NULL,
            payload TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'PENDING',
            retry_count INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL
        )
    """)

    conn.commit()
    conn.close()