# Kontrak API & Messaging — Kelompok 7
## Sistem Pengaduan Fasilitas Kampus (Aplikasi A) & Penugasan Teknisi (Aplikasi B)

Dokumen ini mendefinisikan kontrak komunikasi lintas layanan antara **Aplikasi A (Loket Pengaduan)** dan **Aplikasi B (Penugasan Teknisi Bengkel)** yang berjalan terpisah tanpa berbagi database[cite: 1, 4, 5].

---

## 1. Peta Integrasi Antarlayanan

| Jalur | Arah | Protokol / Broker | Endpoint / Topic / Queue | Batas Waktu & Keandalan |
| :--- | :--- | :--- | :--- | :--- |
| **Katalog Layanan** | App A $\rightarrow$ App B | REST (HTTP/JSON) | `GET /v1/service-categories` | Timeout 3 detik, autentikasi `X-Service-Token`[cite: 3, 4] |
| **Pre-check Kelayakan** | App A $\rightarrow$ App B | gRPC Unary | `EligibilityService/CheckServiceEligibility` (`app-b:50051`) | Deadline 2 detik, protobuf `contracts/eligibility.proto`[cite: 3, 4, 5] |
| **Perintah Penugasan** | App A $\rightarrow$ App B | RabbitMQ | Queue: `assign_technician_queue`<br>DLQ: `assign_technician_dlq` | Transactional Outbox A, Publisher Confirm, Retry maks. 3x, Inbox B + Manual ACK[cite: 3, 4, 5] |
| **Status Tiket** | App B $\rightarrow$ App A | Kafka (KRaft) | Topic: `ticket.status.changed` | Transactional Outbox B, Partition Key `transaction_id`, Manual Commit & Version Guard[cite: 3, 4, 5] |

---

## 2. Kontrak REST & OpenAPI
Spesifikasi OpenAPI 3.1 interaktif tersedia otomatis saat service berjalan:
- **Aplikasi A:** `http://localhost:8001/docs` (JSON schema: `http://localhost:8001/openapi.json`)
- **Aplikasi B:** `http://localhost:8002/docs` (JSON schema: `http://localhost:8002/openapi.json`)

### Endpoint Utama
- `GET /v1/service-categories` (App B): Mengembalikan 12 kategori kerusakan fasilitas kampus beserta jumlah teknisi tersedia (`available_technicians`) dan SLA jam kerja.
- `GET /v1/categories` (App A): Proxy REST dari App A ke App B yang menangani *timeout* (`504`) dan *service unavailable* (`503`) tanpa menampilkan sukses palsu[cite: 4, 6].
- `POST /v1/complaints` (App A): Menjalankan pre-check gRPC ke App B, menyimpan tiket `PENDING` + command outbox dalam satu transaksi SQLite, dan merespons `HTTP 202 Accepted`[cite: 4].

---

## 3. Kontrak gRPC Unary (`contracts/eligibility.proto`)
- **Target Internal:** `app-b:50051`
- **Operasi:** `CheckServiceEligibility(EligibilityRequest) returns (EligibilityResponse)`[cite: 3]
- **Catatan Konsistensi:** Hasil gRPC bersifat *informational pre-check* pada saat pengajuan[cite: 3]. Aplikasi B tetap memvalidasi ulang kuota teknisi dalam transaksi lokal saat memproses *command* dari RabbitMQ untuk mencegah *race condition*[cite: 3].

---

## 4. Skema Command RabbitMQ (`AssignTechnician`)
- **Exchange:** Default exchange (`""`)
- **Queue Utama:** `assign_technician_queue` (`durable=True`)
- **Dead Letter Queue (DLQ):** `assign_technician_dlq` (`durable=True`)
- **Routing Key:** `assign_technician_queue`

### Contoh Payload JSON
```json
{
  "message_id": "7f3c9a12-4b8e-4d1a-9c2e-112233445566",
  "schema_version": "1.0",
  "command_name": "AssignTechnician",
  "transaction_id": "TKT-E3A3372A",
  "correlation_id": "CORR-14E63CABCB1B",
  "occurred_at": "2026-11-28T05:51:45.296364+00:00",
  "data": {
    "ticket_id": "TKT-E3A3372A",
    "reporter_name": "Nazar Rifa Anggara",
    "category_code": "AC-COOL",
    "location": "Ruang 301",
    "description": "AC ruangan mati dan tidak dingin",
    "priority": "HIGH"
  }
}
```

### Kebijakan Reliability & Pemulihan Kegagalan
1. **Outbox & Retry Terbatas (App A):** Tabel `outbox_commands` menyimpan `retry_count` secara persisten di SQLite. Jika publish gagal, percobaan diulang maksimal `3` kali (`retry_count < 3`) sebelum ditandai `FAILED`[cite: 4, 5].
2. **Idempotency / Deduplikasi (App B):** Tabel `inbox_messages` menyimpan `message_id` unik dalam transaksi yang sama dengan pembuatan `work_orders` dan `outbox_events`. Pesan duplikat langsung di-`ACK` tanpa menggandakan penugasan teknisi[cite: 4, 6].
3. **Penanganan Pesan Invalid & Prosedur Pemulihan Manual:** Pesan dengan format JSON rusak atau gagal validasi bisnis (misalnya simulasi `SIMULATE_INVALID`) dipublikasikan ke `assign_technician_dlq` dan dicatat ke tabel `dead_letter_logs` sebelum pesan asal di-`ACK`[cite: 5]. Operator dapat memeriksa pesan gagal melalui UI Bengkel (`http://localhost:3001`), endpoint `GET /v1/operator/dead-letters`, atau panel RabbitMQ Management (`http://localhost:15672`) untuk ditindaklanjuti secara manual[cite: 5, 7].

---

## 5. Skema Event Kafka (`ticket.status.changed`)
- **Topic:** `ticket.status.changed`
- **Partition Key:** `transaction_id` (`ticket_id`) agar seluruh perubahan status satu tiket diproses berurutan pada partisi yang sama[cite: 5].
- **Consumer Group Utama:** `app-a-readmodel-group` (`enable_auto_commit=False`, manual `commit()` setelah transaksi database lokal selesai)[cite: 4, 6].

### Contoh Payload JSON
```json
{
  "event_id": "9a1b2c3d-5e6f-7a8b-9c0d-aabbccddeeff",
  "schema_version": "1.0",
  "event_name": "ticket.status.changed",
  "transaction_id": "TKT-E3A3372A",
  "correlation_id": "CORR-14E63CABCB1B",
  "aggregate_version": 2,
  "occurred_at": "2026-11-28T06:42:36.815317+00:00",
  "data": {
    "ticket_id": "TKT-E3A3372A",
    "status": "IN_PROGRESS",
    "assigned_technician": "Teknisi Tim HVAC #1",
    "note": "Teknisi sudah tiba di lokasi dan mulai melakukan perbaikan."
  }
}
```

### Version Guard & Kafka Replay
1. **Deduplikasi Event:** Tabel `ticket_timeline` di Aplikasi A memiliki constraint `event_id UNIQUE` sehingga event duplikat akibat *at-least-once delivery* tidak diproses dua kali[cite: 4, 5].
2. **Version Guard:** Jika `incoming_version < aggregate_version` yang tersimpan pada tabel `complaints`, perubahan status diabaikan agar data versi lama tidak menimpa status terbaru; jika terdapat lompatan versi (`incoming_version > curr_ver + 1`), sistem mencatat penanda celah versi pada timeline[cite: 5].
3. **Kafka Replay:** Endpoint `POST /v1/admin/kafka-replay` (dapat dipicu dari UI A tab 3) membuat consumer group baru (`demo-replay-group-xxxxxx`) dengan `auto_offset_reset="earliest"` dan menulis hasil rekonstruksi ke database SQLite demo terpisah (`/data/replay_demo.db`) tanpa mengganggu offset consumer group utama maupun memicu ulang command bisnis[cite: 6, 7].