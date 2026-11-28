import os
import sqlite3

DB_PATH = os.getenv("APP_B_DB_PATH", "/data/app_b.db")


def get_connection() -> sqlite3.Connection:
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    conn = get_connection()
    cur = conn.cursor()

    # Tabel kategori layanan fasilitas kampus
    cur.execute("""
        CREATE TABLE IF NOT EXISTS service_categories (
            code TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            unit_name TEXT NOT NULL,
            sla_hours INTEGER NOT NULL,
            available_technicians INTEGER NOT NULL,
            is_active INTEGER NOT NULL DEFAULT 1
        )
    """)

    # Tabel tiket pekerjaan di Bengkel (Aplikasi B)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS work_orders (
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
            updated_at TEXT NOT NULL
        )
    """)

    # Tabel Inbox untuk mencegah pesan duplikat (Idempotency)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS inbox_messages (
            message_id TEXT PRIMARY KEY,
            processed_at TEXT NOT NULL
        )
    """)

    # Tabel Outbox untuk menyimpan event Kafka sebelum dikirim
    cur.execute("""
        CREATE TABLE IF NOT EXISTS outbox_events (
            event_id TEXT PRIMARY KEY,
            transaction_id TEXT NOT NULL,
            correlation_id TEXT NOT NULL,
            aggregate_version INTEGER NOT NULL,
            payload TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'PENDING',
            created_at TEXT NOT NULL
        )
    """)

    # Isi 12 data awal (seed data sintetis) jika tabel masih kosong
    cur.execute("SELECT COUNT(*) FROM service_categories")
    if cur.fetchone()[0] == 0:
        seed_categories = [
            ("AC-COOL", "AC & Pendingin Ruangan", "Tim HVAC", 4, 3, 1),
            ("ELC-PWR", "Kelistrikan & Stopkontak", "Tim Elektro", 2, 2, 1),
            ("NET-WIFI", "Jaringan Internet & Wi-Fi", "Tim NOC Kampus", 2, 4, 1),
            ("AV-PROJ", "Proyektor & Audio Kelas", "Tim Multimedia", 1, 2, 1),
            ("PLM-WTR", "Pipa Air & Toilet", "Tim Sipil", 3, 2, 1),
            ("DOR-LCK", "Pintu, Jendela & Kunci", "Tim Sipil", 4, 2, 1),
            ("FRN-CHR", "Meja & Kursi Kuliah", "Tim Umum", 12, 3, 1),
            ("LAB-PC", "Komputer & Perangkat Lab", "Tim Teknisi Lab", 2, 3, 1),
            ("LFT-ELV", "Lift & Akses Gedung", "Tim Mekanikal", 1, 1, 1),
            ("CLN-HVY", "Kebersihan Area Berat", "Tim Housekeeping", 3, 4, 1),
            ("LGT-RPL", "Lampu & Penerangan", "Tim Elektro", 4, 2, 1),
            ("SEC-CTV", "Kamera CCTV & Akses Kartu", "Tim Keamanan IT", 6, 0, 1),
        ]
        cur.executemany(
            """
            INSERT INTO service_categories
            (code, name, unit_name, sla_hours, available_technicians, is_active)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            seed_categories,
        )

    conn.commit()
    conn.close()