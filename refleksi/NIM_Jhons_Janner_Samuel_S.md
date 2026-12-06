# Refleksi Individu — Proyek Akhir PID-C-05

- **Nama:** Jhons Janner Samuel S
- **NIM:** `[ISI_NIM_ANDA]` *(ubah juga nama berkas menjadi `<NIM>_Jhons_Janner_Samuel_S.md` sebelum pengumpulan)*
- **Kelompok / Topik:** PID-C-05 — Topik 4 (*Fleet Telematics*), Varian A (Bus Kota)
- **Peran Utama:** *Storage, Data Quality, Batch ETL, Warehouse & Airflow Orchestration*

---

## 1. Kontribusi Teknis Utama

Pada proyek PID-C-05 ini saya bertanggung jawab pada pengelolaan kualitas data, pembangkitan data historis 7 hari, pemodelan *data warehouse*, pipeline *batch ETL* Pandas, serta orkestrasi terjadwal dengan Apache Airflow:

1. **Validasi Data Quality Terpusat (`src/bus_pipeline/data_quality.py`):**
   - Merancang validator deterministik dengan *disposition* eksplisit untuk 4 kategori data kotor: `quarantined_missing_coordinates` (koordinat `null`/`0,0`/di luar batas), `excluded_gps_jump` (kecepatan implisit > 60 km/jam), `deduplicated_drop` (`message_id` ganda), dan `retained_raw_only_late` (pesan terlambat/tidak berurutan).
2. **Generator Backfill Historis 7 Hari (`src/bus_pipeline/backfill.py`):**
   - Membangun generator 7 hari (`1` pesan/menit/bus = `201.600` pesan) dengan model gerak kontinu berbasis pencocokan titik vertex halte (*dynamic programming*) dan waktu berhenti (*dwell*) 90 detik, serta penyimpanan idempoten ke MongoDB memakai `_id` deterministik agar pesan duplikat tetap terekam mentah untuk diuji oleh ETL.
3. **Star Schema PostgreSQL (`src/database/warehouse.sql`, `src/bus_pipeline/warehouse.py`):**
   - Merancang 1 tabel fakta (`fact_stop_event`) dan 4 tabel dimensi (`dim_route`, `dim_bus`, `dim_stop`, `dim_time` jam WIB) beserta tabel audit `etl_batch_runs` dan `batch_data_quality_reports`, menggunakan strategi *upsert* idempoten `ON CONFLICT (event_natural_key) DO UPDATE`.
4. **ETL Pandas & Orkestrasi Airflow (`src/bus_pipeline/etl.py`, `src/dags/bus_warehouse_etl.py`, `src/docker/airflow/`):**
   - Mengimplementasikan ekstraksi berpartisi per `bus_id` dari MongoDB ke Pandas, validasi kualitas data batch (`99,96%` tertangkap dari `7.984` injeksi), penurunan fakta kunjungan halte (`8.391` baris), serta penjadwalan DAG Airflow `@daily` dengan `retries=2` dan verifikasi idempotensi otomatis.

---

## 2. Kendala Teknis & Solusi

1. **Positif Palsu `gps_jump` Akibat Resolusi Sampling 1 Menit pada Backfill:**
   - *Kendala:* Pada versi awal backfill, bus di-*snap* langsung ke koordinat halte saat jadwal tiba lalu dikembalikan ke interpolasi koridor menit berikutnya; loncatan posisi ini menyebabkan kecepatan implisit melampaui 60 km/jam sehingga ribuan pembacaan valid tertolak sebagai `gps_jump` dan meningkatkan angka *missed stop* secara tidak wajar.
   - *Solusi:* Mengganti model gerak menjadi *timeline* kontinu antar-vertex halte dengan batas rasio pemulihan keterlambatan (`MAX_RECOVERY_RATIO = 0.2`) dan *dwell* 90 detik di halte. Hasilnya, pada backfill bersih tercatat **0 positif palsu `gps_jump`**, dan pada `dirty_rate=0.01` jumlah `detected` sama persis dengan `injected` (`1.976` dari `1.976`).
2. **Batas Memori Kontainer Saat Memuat 201.600 Dokumen Sekaligus ke Pandas:**
   - *Kendala:* Memuat seluruh dokumen koleksi MongoDB sekaligus ke satu DataFrame Pandas saat Spark dan Airflow sedang aktif memicu *Out-Of-Memory* (`exit 137`) di lingkungan Dev Container ±6 GB RAM.
   - *Solusi:* Mempartisi query dan transformasi ETL per `bus_id` (~10.080 baris per iterasi) serta memproyeksikan hanya kolom yang dibutuhkan dari MongoDB, sehingga kebutuhan memori turun drastis tanpa mengubah hasil fakta maupun hitungan kualitas data.

---

## 3. Pembelajaran Utama

- Memahami pentingnya merancang kunci alami (*natural key*) pada grain tabel fakta sejak awal agar pipeline ETL aman dijalankan berulang (*idempotent*) ketika Airflow melakukan *retry* atau pemuatan ulang terjadwal.
- Mempelajari bahwa kualitas data pada sistem telematika sangat bergantung pada keselarasan antara resolusi waktu pencuplikan sensor, batasan fisika kendaraan (kecepatan maksimum), dan urutan pemrosesan kronologis per unit perangkat.
