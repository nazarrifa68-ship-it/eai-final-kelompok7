# Final Project EAI — Kelompok 7
## Sistem Pengaduan Fasilitas Kampus (Aplikasi A) & Penugasan Teknisi Bengkel (Aplikasi B)

Aplikasi terintegrasi berbasis **Event-Driven Architecture (EDA)** dan **Service-Oriented Integration** yang menghubungkan portal pelaporan kerusakan fasilitas kampus (**Aplikasi A**) dengan sistem antrean dan penugasan teknisi bengkel (**Aplikasi B**). Kedua aplikasi berjalan secara terpisah dengan antarmuka pengguna (UI), backend API, dan database SQLite masing-masing tanpa pembacaan tabel lintas database.

### Anggota Kelompok 7
| NIM | Nama Anggota | Peran Utama |
| :--- | :--- | :--- |
| **2413000010** | Kevin Moreno Damanik | QA Tester, Verifikasi *Fresh Clone* & *Reproducibility* |
| **2413000013** | Nazar Rifa Anggara | Lead Developer, Arsitektur Docker & Integrasi Messaging |
| **2413000016** | Dinda Maharani | Dokumentasi Teknis, Kontrak Skema & Video Demo |

---

## 1. Arsitektur & Peta Integrasi

```text
[Browser Pelapor :3000]                     [Browser Operator :3001]
          │                                            │
          ▼                                            ▼
┌───────────────────┐                        ┌───────────────────┐
│   Web A (Nginx)   │                        │   Web B (Nginx)   │
└─────────┬─────────┘                        └─────────┬─────────┘
          │ HTTP/JSON                                  │ HTTP/JSON + X-Operator-Token
          ▼                                            ▼
┌───────────────────┐   1. REST GET /v1/categories   ┌───────────────────┐
│  App A (FastAPI)  │ ─────────────────────────────► │  App B (FastAPI)  │
│    Port :8001     │   2. gRPC CheckEligibility     │  :8002 & :50051   │
│                   │ ─────────────────────────────► │                   │
│  [SQLite: app_a]  │                                │  [SQLite: app_b]  │
│  - complaints     │   3. RabbitMQ Command          │  - service_cat    │
│  - timeline       │ ────► (assign_technician) ───► │  - work_orders    │
│  - outbox_cmd     │                                │  - inbox_messages │
│                   │   4. Kafka Event               │  - outbox_events  │
│                   │ ◄─── (ticket.status.changed) ──│  - dead_letter    │
└───────────────────┘                                └───────────────────┘
```

### Empat Mekanisme Integrasi Wajib
1. **REST API (`GET /v1/service-categories`):** Backend A (`GET /v1/categories`) mengambil katalog 12 kategori kerusakan fasilitas dari Backend B dengan autentikasi wajib `X-Service-Token`, validasi status HTTP, dan *timeout* **3 detik**.
2. **gRPC Unary (`EligibilityService/CheckServiceEligibility`):** Sebelum menyimpan keluhan baru, Backend A melakukan *pre-check* kelayakan dan ketersediaan teknisi ke server gRPC B (`app-b:50051`) berdasarkan kontrak `contracts/eligibility.proto` dengan *deadline* **2 detik**.
3. **RabbitMQ Command (`AssignTechnician`):** Backend A menyimpan tiket (`PENDING`) dan pesan *command* ke tabel `outbox_commands` dalam satu transaksi SQLite, lalu *dispatcher* menerbitkannya ke durable queue `assign_technician_queue` dengan *publisher confirms* (maksimal 3 kali *retry*). Worker B memvalidasi ulang kuota teknisi, mencatat `message_id` ke `inbox_messages` (anti-duplikat), menyimpan *work order* serta *outbox event* dalam satu transaksi lokal, lalu mengirim manual `ACK`.
4. **Kafka Event (`ticket.status.changed`):** *Dispatcher* B mengirim perubahan status tiket (`ASSIGNED`, `IN_PROGRESS`, `COMPLETED`) ke topik `ticket.status.changed` menggunakan `transaction_id` sebagai *partition key*. Consumer A (`app-a-readmodel-group`) mematikan *auto-commit*, menerapkan *deduplication* (`event_id` unik) serta *version guard* (`aggregate_version`), memperbarui *read model* SQLite A, lalu melakukan manual *commit offset*.

---

## 2. Struktur Repository

```text
eai-final-kelompok7/
├── app-a/                      # Backend Aplikasi A (FastAPI, gRPC Client, Outbox Dispatcher, Kafka Consumer)
│   ├── database.py             # Skema SQLite A (complaints, ticket_timeline, outbox_commands)
│   ├── main.py                 # Endpoint REST A, worker outbox RabbitMQ, consumer Kafka & endpoint replay
│   ├── requirements.txt        # Dependency Python terkunci untuk Aplikasi A
│   └── Dockerfile              # Image builder Aplikasi A + kompilasi protobuf
├── app-b/                      # Backend Aplikasi B (FastAPI, gRPC Server, RabbitMQ Worker, Kafka Dispatcher)
│   ├── database.py             # Skema SQLite B + 12 seed data kategori layanan fasilitas
│   ├── main.py                 # Endpoint REST/Operator B, gRPC servicer, worker RabbitMQ, DLQ & dispatcher Kafka
│   ├── requirements.txt        # Dependency Python terkunci untuk Aplikasi B
│   └── Dockerfile              # Image builder Aplikasi B + kompilasi protobuf
├── web-a/                      # Frontend UI Aplikasi A (Nginx static web, auto-polling & stepper)
│   ├── index.html              # Struktur halaman loket pengaduan
│   ├── styles.css              # Styling antarmuka UI A
│   ├── app.js                  # Logika interaktif, pencarian, filter & Kafka replay
│   └── Dockerfile
├── web-b/                      # Frontend UI Aplikasi B (Nginx static web, dasbor operator & kontrol worker)
│   ├── index.html              # Struktur halaman ruang bengkel operator
│   ├── styles.css              # Styling antarmuka UI B
│   ├── app.js                  # Logika autentikasi token, filter teknisi, status worker & DLQ
│   └── Dockerfile
├── contracts/                  # Kontrak integrasi antarlayanan
│   ├── eligibility.proto       # Definisi layanan & pesan gRPC CheckServiceEligibility
│   └── messaging-schemas.md    # Dokumentasi skema command RabbitMQ, event Kafka, retry & DLQ
├── tests/                      # Automated unit, contract & integration tests (9 tests)
│   ├── test_app_a.py           # Uji timeout REST, deadline gRPC, idempotency DB & E2E broker nyata
│   └── test_app_b.py           # Uji katalog REST, otorisasi operator, gRPC logic, pause/resume & outbox
├── docs/                       # Dokumentasi reproduksibilitas & hasil pengujian
│   └── reproducibility.md      # Catatan pengujian fresh clone & verifikasi skenario kegagalan
├── compose.yaml                # Orkestrasi 6 container (RabbitMQ, Kafka KRaft, App A, App B, Web A, Web B)
├── .env.example                # Template variabel lingkungan lokal tanpa secret produksi
├── .gitignore                  # Pengecualian file lokal (.env, *.db, __pycache__, .pytest_cache)
├── README.md                   # Panduan instalasi, pengoperasian & troubleshooting
└── CONTRIBUTIONS.md            # Pembagian peran, tugas & bukti kontribusi tiap anggota
```

---

## 3. Prasyarat & Cara Menjalankan (*Fresh Clone*)

### Prasyarat Perangkat
- **Git**
- **Docker Engine / Docker Desktop** (pastikan Linux containers aktif dan Docker Engine berjalan)
- Koneksi internet saat build pertama kali untuk mengunduh base image (`python:3.11-slim`, `rabbitmq:3.13-management-alpine`, `apache/kafka:3.8.0`, `nginx:alpine`)

### Langkah Startup dari Awal
```bash
# 1. Clone repository pada folder baru
git clone [https://github.com/nazarrifa68-ship-it/eai-final-kelompok7.git](https://github.com/nazarrifa68-ship-it/eai-final-kelompok7.git)
cd eai-final-kelompok7

# 2. Salin template konfigurasi menjadi .env lokal
# Linux / macOS / Git Bash:
cp .env.example .env
# Windows PowerShell:
# Copy-Item .env.example .env

# 3. Validasi sintaks Docker Compose
docker compose config --quiet

# 4. Bangun image dan jalankan seluruh service di latar belakang
docker compose up -d --build

# 5. Periksa status kesehatan seluruh container
docker compose ps
docker compose logs --tail 100
```

### Indikator Sistem Siap Digunakan
Sistem dinyatakan siap apabila seluruh container berikut tampil pada `docker compose ps`:
- `eai-g07-rabbitmq` — **`Up (healthy)`**
- `eai-g07-kafka` — **`Up (healthy)`**
- `eai-g07-app-b` — **`Up (healthy)`**
- `eai-g07-app-a` — **`Up (healthy)`**
- `eai-g07-web-a` — **`Up`**
- `eai-g07-web-b` — **`Up`**

---

## 4. Daftar URL Lokal, Port & Kredensial Demo

| Komponen | URL Akses Lokal | Kredensial / Keterangan |
| :--- | :--- | :--- |
| **UI Aplikasi A (Loket Pengaduan)** | `http://localhost:3000` | Login demo pelapor (default: `Nazar Rifa Anggara`) |
| **UI Aplikasi B (Ruang Bengkel)** | `http://localhost:3001` | Token Operator: `operator-bengkel-kelompok7` |
| **REST & OpenAPI Swagger A** | `http://localhost:8001/docs` | Backend Loket Pengaduan |
| **REST & OpenAPI Swagger B** | `http://localhost:8002/docs` | Backend Penugasan Teknisi |
| **RabbitMQ Management UI** | `http://localhost:15672` | Username: `guest` \| Password: `guest` |
| **gRPC Server B (Internal)** | `app-b:50051` | Diakses internal oleh `app-a` dalam network `eai-net` |
| **Kafka Broker KRaft (Internal)** | `kafka:9092` | Diakses internal oleh `app-a` dan `app-b` dalam `eai-net` |

---

## 5. Menjalankan Pengujian Otomatis (*Automated Tests*)

Tersedia **9 pengujian otomatis** (`pytest`) yang mencakup pengujian unit, kontrak, *idempotency*, penanganan error/timeout, dan integrasi broker nyata (RabbitMQ & Kafka):

```bash
# Menjalankan 5 pengujian pada Aplikasi B
docker compose exec app-b python -m pytest -v tests/test_app_b.py

# Menjalankan 4 pengujian pada Aplikasi A (termasuk uji E2E RabbitMQ & Kafka nyata)
docker compose exec app-a python -m pytest -v tests/test_app_a.py
```

---

## 6. Panduan Skenario Demo & Pengujian Kegagalan

1. **Happy Path Dua UI & Penelusuran `correlation_id`:**
   - Buka `http://localhost:3000`, login, pilih kategori (misalnya `AC-COOL`), isi lokasi & keluhan, lalu klik **Kirim Pengaduan**.
   - Catat `Ticket ID` (`TKT-...`) dan `Correlation ID` (`CORR-...`).
   - Buka `http://localhost:3001`, login dengan token `operator-bengkel-kelompok7`. Tiket akan otomatis muncul dengan status `ASSIGNED` (`v1`).
   - Klik **Mulai Kerjakan** (`IN_PROGRESS`, `v2`) lalu **Tandai Selesai** (`COMPLETED`, `v3`). Kembali ke `http://localhost:3000` tab **2. Daftar Pengaduan** dan **3. Detail Timeline** untuk melihat riwayat versi sinkron otomatis.
2. **Pause & Resume Worker B (Antrean RabbitMQ Tertahan Aman):**
   - Pada `http://localhost:3001`, klik **Pause Worker B** (status worker berubah menjadi `PAUSED`, sementara API B tetap hidup).
   - Kirim tiket baru dari `http://localhost:3000`. Tiket akan tertahan berstatus `PENDING` di Aplikasi A dan pesan menumpuk di queue `assign_technician_queue` (dapat dipantau di `http://localhost:15672`).
   - Klik **Resume Worker B** pada `http://localhost:3001`; antrean langsung diproses dan status tiket di UI A otomatis berubah menjadi `ASSIGNED`.
3. **Pesan Invalid / Masuk Dead Letter Queue (DLQ):**
   - Klik tombol **Simulasi Pesan Invalid (DLQ)** di `http://localhost:3000` (atau isi deskripsi dengan kata kunci `SIMULATE_INVALID`).
   - Worker B menolak pesan tersebut, memindahkannya ke `assign_technician_dlq` sebelum melakukan `ACK` pada pesan asal, dan menampilkannya pada tabel **Dead Letter Queue (DLQ)** di `http://localhost:3001`.
4. **Kafka Replay ke Read Model Terpisah:**
   - Buka `http://localhost:3000` -> tab **3. Detail Timeline & Kafka Replay** -> klik **Jalankan Kafka Replay Sekarang**.
   - Sistem membuat *consumer group* baru (`demo-replay-group-xxxxxx`) dan membangun ulang tabel `replay_tickets` pada database terpisah (`/data/replay_demo.db`) dari offset awal tanpa mengubah *consumer group* utama (`app-a-readmodel-group`) maupun menggandakan transaksi bisnis.
5. **Akses Operator Tidak Berwenang:**
   - Akses `GET /v1/work-orders` atau `POST /v1/operator/worker/pause` pada `http://localhost:8002/docs` tanpa header `X-Operator-Token` atau dengan token salah akan ditolak dengan **HTTP 401 Unauthorized**.

---

## 7. Panduan Pengoperasian & Pemulihan Lokal

### Menghentikan & Menyalakan Ulang Layanan (Tanpa Menghapus Data)
```bash
# Menghentikan seluruh container dengan tetap mempertahankan volume SQLite, RabbitMQ, dan Kafka
docker compose stop

# Menyalakan kembali seluruh container yang berhenti
docker compose start
```
> **Peringatan:** Hindari menjalankan `docker compose down -v` untuk penghentian rutin karena flag `-v` akan menghapus seluruh volume database dan broker.

### Backup & Restore Database SQLite
```bash
# Backup database SQLite Aplikasi A dan Aplikasi B ke direktori host
docker cp eai-g07-app-a:/data/app_a.db ./backup_app_a.db
docker cp eai-g07-app-b:/data/app_b.db ./backup_app_b.db

# Restore database SQLite dari file backup
docker cp ./backup_app_a.db eai-g07-app-a:/data/app_a.db
docker cp ./backup_app_b.db eai-g07-app-b:/data/app_b.db
docker compose restart app-a app-b
```

### Reset Data Demo ke Kondisi Awal
```bash
docker compose down -v
docker compose up -d --build
```

### Rollback Versi Aplikasi
```bash
# Kembali ke commit atau tag stabil sebelumnya
git checkout <COMMIT_SHA_SEBELUMNYA>
docker compose up -d --build
```

---

## 8. Artefak Pengumpulan & Video Demo
- **Tag Release Final:** `final-v1.0`
- **Tautan Video Demo (3–5 Menit):** `<ISI_TAUTAN_GOOGLE_DRIVE_ATAU_YOUTUBE_UNLISTED_DISINI>`

---

## 9. Keterbatasan Sistem & Pengungkapan Bantuan Eksternal

- **Keterbatasan Sistem:**
  - Penyimpanan persisten menggunakan SQLite per layanan dan broker dijalankan dalam mode *single-node* lokal (Kafka KRaft tanpa ZooKeeper dan RabbitMQ *single-node*), sehingga ditujukan untuk lingkungan pengembangan/demonstrasi lokal dan belum mendukung *horizontal scaling* multi-node.
  - Konsistensi lintas layanan menerapkan pola *at-least-once delivery* melalui *Transactional Outbox*, *Inbox Deduplication*, dan *Version Guard* (bukan *distributed two-phase commit* / *exactly-once* global).
- **Pengungkapan Bantuan Eksternal / AI:**
  - Penyusunan struktur kode aplikasi, perombakan antarmuka pengguna, skrip pengujian otomatis, dan dokumentasi teknis dibantu oleh asisten AI sebagai alat bantu pengembangan, kemudian diintegrasikan, dijalankan, diuji, dan diverifikasi sepenuhnya oleh anggota Kelompok 7.