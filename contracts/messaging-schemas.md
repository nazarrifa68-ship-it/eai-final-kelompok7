# Kontrak API & Messaging — Kelompok 7
## Sistem Pengaduan Fasilitas Kampus (Aplikasi A) & Penugasan Teknisi (Aplikasi B)

Dokumen ini mendefinisikan kontrak komunikasi lintas layanan antara **Aplikasi A (Loket Pengaduan)** dan **Aplikasi B (Penugasan Teknisi Bengkel)** yang berjalan terpisah tanpa berbagi database.

---

## 1. Peta Integrasi Antarlayanan

| Jalur | Arah | Protokol / Broker | Endpoint / Topic / Queue | Batas Waktu & Keandalan |
| :--- | :--- | :--- | :--- | :--- |
| **Katalog Layanan** | App A -> App B | REST (HTTP/JSON) | `GET /v1/service-categories` | Timeout 3 detik, autentikasi wajib `X-Service-Token` |
| **Pre-check Kelayakan** | App A -> App B | gRPC Unary | `EligibilityService/CheckServiceEligibility` (`app-b:50051`) | Deadline 2 detik, protobuf `contracts/eligibility.proto` |
| **Perintah Penugasan** | App A -> App B | RabbitMQ | Queue: `assign_technician_queue`<br>DLQ: `assign_technician_dlq` | Transactional Outbox A, Publisher Confirm, Retry maks. 3x, Inbox B + Manual ACK |
| **Status Tiket** | App B -> App A | Kafka (KRaft) | Topic: `ticket.status.changed` | Transactional Outbox B, Partition Key `transaction_id`, Manual Commit & Version Guard |

---

## 2. Kontrak REST & OpenAPI
Spesifikasi OpenAPI 3.1 interaktif tersedia otomatis saat service berjalan:
- **Aplikasi A:** `http://localhost:8001/docs` (JSON schema: `http://localhost:8001/openapi.json`)
- **Aplikasi B:** `http://localhost:8002/docs` (JSON schema: `http://localhost:8002/openapi.json`)

### Endpoint Utama
- `GET /v1/service-categories` (App B): Mengembalikan 12 kategori kerusakan fasilitas kampus beserta jumlah teknisi tersedia (`available_technicians`) dan SLA jam kerja. Memerlukan header `X-Service-Token`.
- `GET /v1/categories` (App A): Proxy REST dari App A ke App B yang menangani *timeout* (`504`) dan *service unavailable* (`503`) tanpa menampilkan sukses palsu.
- `POST /v1/complaints` (App A): Menjalankan pre-check gRPC ke App B, menyimpan tiket `PENDING` + command outbox dalam satu transaksi SQLite, dan merespons `HTTP 202 Accepted`.

### Ringkasan Kode Status HTTP
| Kode Status | Kondisi & Makna |
| :--- | :--- |
| `200 OK` | Permintaan berhasil diproses (`GET` katalog/daftar/detail tiket/work orders/DLQ, serta `POST` update status & kontrol worker). |
| `202 Accepted` | Pengaduan diterima (`POST /v1/complaints`), lolos pre-check gRPC, serta tersimpan bersama *command outbox* untuk diproses asinkron. |
| `400 Bad Request` | Pengaduan ditolak oleh gRPC pre-check (`eligible=false`, misalnya kuota teknisi `0` atau kategori tidak aktif) atau input payload tidak valid. |
| `401 Unauthorized` | Akses endpoint operator App B (`/v1/work-orders*`, `/v1/operator/*`) ditolak karena header `X-Operator-Token` kosong atau salah. |
| `403 Forbidden` | Akses endpoint internal App B (`GET /v1/service-categories`) ditolak karena header `X-Service-Token` kosong atau salah. |
| `502 Bad Gateway` | Backend A menerima respons error HTTP dari Backend B saat memanggil REST katalog. |
| `503 Service Unavailable` | Backend B atau layanan gRPC B tidak dapat dihubungi / sedang offline. |
| `504 Gateway Timeout` | Batas waktu panggilan antarlayanan terlampaui (REST *timeout* `3` detik atau gRPC *deadline* `2` detik). |

---

## 3. Kontrak gRPC Unary (`contracts/eligibility.proto`)
- **Target Internal:** `app-b:50051`
- **Operasi:** `CheckServiceEligibility(EligibilityRequest) returns (EligibilityResponse)`
- **Catatan Konsistensi:** Hasil gRPC bersifat *informational pre-check* pada saat pengajuan. Aplikasi B tetap memvalidasi ulang kuota teknisi dalam transaksi lokal saat memproses *command* dari RabbitMQ untuk mencegah *race condition*.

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
1. **Outbox & Retry Terbatas (App A):** Tabel `outbox_commands` menyimpan `retry_count` secara persisten di SQLite. Jika publish gagal, percobaan diulang maksimal `3` kali (`retry_count < 3`) sebelum ditandai `FAILED`.
2. **Idempotency / Deduplikasi (App B):** Tabel `inbox_messages` menyimpan `message_id` unik dalam transaksi yang sama dengan pembuatan `work_orders` dan `outbox_events`. Pesan duplikat langsung di-`ACK` tanpa menggandakan penugasan teknisi.
3. **Penanganan Pesan Invalid & Prosedur Pemulihan Manual:** Pesan dengan format JSON rusak atau gagal validasi bisnis (misalnya simulasi `SIMULATE_INVALID`) dipublikasikan ke `assign_technician_dlq` dan dicatat ke tabel `dead_letter_logs` sebelum pesan asal di-`ACK`. Operator dapat memeriksa pesan gagal melalui UI Bengkel (`http://localhost:3001`), endpoint `GET /v1/operator/dead-letters`, atau panel RabbitMQ Management (`http://localhost:15672`) untuk ditindaklanjuti secara manual.

---

## 5. Skema Event Kafka (`ticket.status.changed`)
- **Topic:** `ticket.status.changed`
- **Partition Key:** `transaction_id` (`ticket_id`) agar seluruh perubahan status satu tiket diproses berurutan pada partisi yang sama.
- **Consumer Group Utama:** `app-a-readmodel-group` (`enable_auto_commit=False`, manual `commit()` setelah transaksi database lokal selesai).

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
1. **Deduplikasi Event:** Tabel `ticket_timeline` di Aplikasi A memiliki constraint `event_id UNIQUE` sehingga event duplikat akibat *at-least-once delivery* tidak diproses dua kali.
2. **Version Guard:** Jika `incoming_version < aggregate_version` yang tersimpan pada tabel `complaints`, perubahan status diabaikan agar data versi lama tidak menimpa status terbaru; jika terdapat lompatan versi (`incoming_version > curr_ver + 1`), sistem mencatat penanda celah versi pada timeline.
3. **Kafka Replay:** Endpoint `POST /v1/admin/kafka-replay` (dapat dipicu dari UI A tab 3) membuat consumer group baru (`demo-replay-group-xxxxxx`) dengan `auto_offset_reset="earliest"` dan menulis hasil rekonstruksi ke database SQLite demo terpisah (`/data/replay_demo.db`) tanpa mengganggu offset consumer group utama maupun memicu ulang command bisnis.