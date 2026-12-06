# Panduan Rekaman Video Demo (≤ 5 Menit) — PID-C-05

Dokumen ini memandu langkah rekaman `video-demo.mp4` (atau tautan di `video-demo.link`) agar seluruh kriteria penilaian pada `RUBRIK.md` dan `TOPIK-4.md` terlihat jelas dalam waktu maksimal **5 menit**.

## Persiapan Sebelum Rekaman (1–2 menit sebelum mulai merekam)

1. Jalankan sistem dari root repository:
   ```bash
   FORCE_BACKFILL=true docker compose up --build -d
   ```
   *(Catatan: `FORCE_BACKFILL=true` hanya diperlukan satu kali jika volume lama masih berisi backfill versi awal; setelah selesai cukup `docker compose up -d`.)*
2. Tunggu ±2 menit hingga DAG `pid_c05_bus_warehouse_etl` pada Airflow selesai (`http://127.0.0.1:8080`, login `admin` / `admin`).
3. Siapkan tiga tab/jendela:
   - Tab 1: Dashboard Armada (`http://127.0.0.1:5000`)
   - Tab 2: Airflow UI (`http://127.0.0.1:8080`)
   - Terminal: di direktori `/workspaces/PID-C-05`

---

## Alur Rekaman Video (Target Durasi: 4 Menit 30 Detik)

### Segmen 1 — Pembukaan & Arsitektur Stack (00:00 – 00:45)
- Sebutkan identitas kelompok **PID-C-05**, **Topik 4 — Fleet Telematics, Varian A (Bus Kota Malang Raya)** beserta 3 anggota kelompok.
- Tampilkan di terminal `docker compose ps` yang memperlihatkan seluruh 10 layanan aktif (`mqtt`, `bridge`, `kafka`, `simulator`, `spark-streaming`, `mongo`, `mysql`, `postgres`, `airflow`, `dashboard`).

### Segmen 2 — Peta Real-Time 20 Bus, Geofence & KPI Streaming (00:45 – 02:00)
- Buka `http://127.0.0.1:5000`.
- Tunjukkan **20 bus bergerak real-time** (1 pesan/detik/bus) di atas **2 koridor berwarna** (`MLG-01` biru Hamid Rusdi–Batu, `MLG-02` oranye Talangagung–Madyopuro) dan **11 halte ber-geofence 50 m** (klik popup salah satu halte & garis rute, serta *toggle* kontrol layer).
- Tunjukkan bagian **KPI streaming (window 1 & 15 menit)** (kecepatan rata-rata serta jumlah bus bergerak > 1 km/jam vs berhenti ≤ 1 km/jam) dan bagian **Event halte dan alert rute** (*arrival*, *departure*, *late_arrival*, *missed_stop*, *route_deviation*).

### Segmen 3 — Orkestrasi Airflow, Star Schema & Idempotensi (02:00 – 03:15)
- Buka Airflow UI (`http://127.0.0.1:8080`), klik DAG `pid_c05_bus_warehouse_etl` (jadwal `@daily`, `retries=2`), dan tunjukkan Graph 4 task hijau: `ensure_warehouse_schema >> ensure_backfill_data >> run_pandas_etl >> verify_warehouse_idempotency`.
- Di terminal, tunjukkan isi star schema PostgreSQL dan bukti idempotensi singkat:
  ```bash
  docker compose exec postgres psql -U pid -d pid -c "SELECT (SELECT count(*) FROM dim_route) AS routes, (SELECT count(*) FROM dim_bus) AS buses, (SELECT count(*) FROM dim_stop) AS stops, (SELECT count(*) FROM fact_stop_event) AS facts;"
  ```

### Segmen 4 — Dashboard Historis 7 Hari & Data Quality (03:15 – 04:30)
- Kembali ke `http://127.0.0.1:5000`, gulir ke **Perbandingan Performa Rute (7 Hari)**:
  - Tunjukkan **Rute Terbaik `MLG-01`** (`93,01%` tepat waktu, telat rata-rata `110` dtk, `80` missed stop) vs **Rute Terburuk `MLG-02`** (`59,30%` tepat waktu, telat rata-rata `264` dtk, `298` missed stop).
- Tunjukkan bagian **Ringkasan Data Quality (Streaming & Batch ETL)** untuk ke-4 jenis data kotor (`missing_coordinates` `1.986/1.986`, `gps_jump` `1.976/1.976`, `duplicate` `2.004/2.004`, `late_out_of_order` `2.018/2.015`) beserta *disposition*-nya, lalu tutup presentasi.
