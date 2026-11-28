# Laporan Uji Reproduksibilitas (*Fresh Clone*) — Kelompok 7

Dokumen ini mencatat hasil pengujian instalasi bersih (*fresh clone*) dan verifikasi seluruh skenario fungsional maupun kegagalan pada proyek **Sistem Pengaduan Fasilitas & Penugasan Teknisi (Kelompok 7)**[cite: 11, 12].

---

## 1. Informasi Lingkungan Pengujian
- **Anggota Penguji:** Kevin Moreno Damanik (2413000010) & Nazar Rifa Anggara (2413000013)
- **Repository GitHub:** `https://github.com/nazarrifa68-ship-it/eai-final-kelompok7`
- **Sistem Operasi:** Windows 11 (64-bit) dengan WSL2 backend
- **Runtime:** Docker Desktop & Docker Compose v2
- **Target Tag / Versi:** `final-v1.0` *(Commit SHA lengkap dicatat saat pengumpulan di LMS)*[cite: 12]

---

## 2. Langkah Pengujian Fresh Clone yang Dijalankan
Pengujian dilakukan pada direktori baru tanpa menyalin file `.env` ataupun database lokal dari lingkungan pengembangan awal[cite: 7, 11]:

```bash
git clone [https://github.com/nazarrifa68-ship-it/eai-final-kelompok7.git](https://github.com/nazarrifa68-ship-it/eai-final-kelompok7.git)
cd eai-final-kelompok7
cp .env.example .env
docker compose config --quiet
docker compose up -d --build
docker compose ps
```

### Status Kesehatan Container (`docker compose ps`)
| Nama Container | Service | Port Host | Status Verifikasi |
| :--- | :--- | :--- | :--- |
| `eai-g07-rabbitmq` | `rabbitmq` | `127.0.0.1:5672`, `127.0.0.1:15672` | `Up (healthy)` |
| `eai-g07-kafka` | `kafka` | Internal `kafka:9092` | `Up (healthy)` |
| `eai-g07-app-b` | `app-b` | `127.0.0.1:8002` (gRPC `:50051`) | `Up (healthy)` |
| `eai-g07-app-a` | `app-a` | `127.0.0.1:8001` | `Up (healthy)` |
| `eai-g07-web-a` | `web-a` | `127.0.0.1:3000` | `Up` |
| `eai-g07-web-b` | `web-b` | `127.0.0.1:3001` | `Up` |

---

## 3. Matriks Hasil Verifikasi Skenario & Pengujian

| No | Skenario Pengujian | Perintah / Langkah Uji | Hasil yang Diamati | Status |
| :--- | :--- | :--- | :--- | :--- |
| 1 | **Automated Tests App B (5 tests)** | `docker compose exec app-b python -m pytest -v tests/test_app_b.py` | 12 seed data kategori tersedia, otorisasi operator `401`, logika gRPC kuota teknisi, kontrol pause/resume worker, serta update status + outbox event versi `v2` lulus. | **LULUS (5/5)** |
| 2 | **Automated Tests App A & Broker Nyata (4 tests)** | `docker compose exec app-a python -m pytest -v tests/test_app_a.py` | Simulasi timeout REST (`504`), deadline gRPC (`504`), constraint unik `event_id`, dan alur end-to-end RabbitMQ + Kafka nyata lulus. | **LULUS (4/4)** |
| 3 | **Happy Path Dua UI & Correlation ID** | Kirim pengaduan di `http://localhost:3000`, proses di `http://localhost:3001` (`ASSIGNED` $\rightarrow$ `IN_PROGRESS` $\rightarrow$ `COMPLETED`). | Tiket muncul otomatis di UI B, perubahan status & versi (`v1` $\rightarrow$ `v3`) tersinkron ke timeline UI A dengan `correlation_id` yang sama. | **LULUS** |
| 4 | **Pause & Resume Worker B** | Klik **Pause Worker B** di UI B, kirim tiket baru dari UI A, cek antrean di `http://localhost:15672`, lalu klik **Resume Worker B**. | API B tetap merespons REST & gRPC; pesan bertahan di `assign_technician_queue` saat paused dan langsung diproses menjadi `ASSIGNED` setelah resume. | **LULUS** |
| 5 | **Kontrak Invalid / Dead Letter Queue** | Kirim keluhan dengan deskripsi mengandung `SIMULATE_INVALID`. | Pesan dipindahkan ke `assign_technician_dlq` dan tercatat di tabel DLQ pada UI B sebelum pesan asal di-`ACK`. | **LULUS** |
| 6 | **Persistensi Restart Aplikasi** | Jalankan `docker compose stop` lalu `docker compose start`. | Seluruh riwayat tiket, timeline, outbox, dan inbox di volume SQLite bertahan tanpa kehilangan data. | **LULUS** |
| 7 | **Kafka Replay** | Klik **Jalankan Kafka Replay Sekarang** pada tab 3 UI A. | Consumer group demo baru membaca seluruh event dari offset awal dan membangun `/data/replay_demo.db` tanpa menggandakan transaksi bisnis. | **LULUS** |
| 8 | **Akses Operator Tidak Berwenang** | Panggil endpoint `/v1/work-orders` tanpa header `X-Operator-Token`. | Ditolak dengan `HTTP 401 Unauthorized`. | **LULUS** |

---

## 4. Catatan Kendala & Solusi Selama Pengujian
- **Kendala Path Python saat Menjalankan `pytest` di Container:** Menjalankan `pytest` secara langsung tanpa modul Python menyebabkan `ModuleNotFoundError: No module named 'database'` karena direktori kerja `/app` belum masuk ke `sys.path`.
- **Solusi:** Menjalankan pengujian menggunakan perintah `python -m pytest -v tests/...` dan mendokumentasikannya secara eksplisit di `README.md`[cite: 13].