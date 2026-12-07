# Refleksi Individu — Proyek Akhir PID-C-05

- **Nama:** Jhons Janner Samuel S
- **NIM:** 245150301111009
- **Kelompok / Topik:** PID-C-05 — Topik 4 (*Fleet Telematics*), Varian A (Bus Kota)
- **Peran Utama:** *Storage, Data Quality, Batch ETL, Warehouse & Airflow Orchestration*

---

## 1. Kontribusi Teknis Utama

Pada proyek PID-C-05 ini saya bertanggung jawab pada pengelolaan kualitas data, pembangkitan data historis 7 hari, pemodelan *data warehouse*, pipeline *batch ETL* Pandas, serta orkestrasi terjadwal dengan Apache Airflow:

1. **Validasi Data Quality Terpusat (`src/bus_pipeline/data_quality.py`):**
   - Membuat sistem validasi untuk memeriksa data GPS yang masuk dan mengelompokkannya menjadi 4 jenis masalah, yaitu koordinat tidak valid (quarantined_missing_coordinates), perpindahan GPS yang tidak wajar (excluded_gps_jump), pesan duplikat (deduplicated_drop), dan pesan yang terlambat atau tidak berurutan (retained_raw_only_late).
2. **Generator Backfill Historis 7 Hari (`src/bus_pipeline/backfill.py`):**
   - Membangun generator 7 hari (`1` pesan/menit/bus = `201.600` pesan) dengan model gerak kontinu berbasis pencocokan titik vertex halte (*dynamic programming*) dan waktu berhenti (*dwell*) 90 detik, serta penyimpanan idempoten ke MongoDB memakai `_id` deterministik agar pesan duplikat tetap terekam mentah untuk diuji oleh ETL.
3. **Star Schema PostgreSQL (`src/database/warehouse.sql`, `src/bus_pipeline/warehouse.py`):**
   - Merancang 1 tabel fakta (`fact_stop_event`) dan 4 tabel dimensi (`dim_route`, `dim_bus`, `dim_stop`, `dim_time` jam WIB) beserta tabel audit `etl_batch_runs` dan `batch_data_quality_reports`, menggunakan strategi *upsert* idempoten `ON CONFLICT (event_natural_key) DO UPDATE`.
4. **ETL Pandas & Orkestrasi Airflow (`src/bus_pipeline/etl.py`, `src/dags/bus_warehouse_etl.py`, `src/docker/airflow/`):**
   - Mengimplementasikan ekstraksi berpartisi per `bus_id` dari MongoDB ke Pandas, validasi kualitas data batch (`99,96%` tertangkap dari `7.984` injeksi), penurunan fakta kunjungan halte (`8.391` baris), serta penjadwalan DAG Airflow `@daily` dengan `retries=2` dan verifikasi idempotensi otomatis.

---

## 2. Kendala Teknis & Solusi

1. **Positif Palsu `gps_jump` Akibat Resolusi Sampling 1 Menit pada Backfill:**
   - Kendala: Pada awal pembuatan data historis, posisi bus langsung dipindahkan ke titik halte saat jadwal berhenti tiba, kemudian kembali ke jalur sebelumnya pada menit berikutnya. Hal ini menyebabkan perubahan posisi yang terlalu jauh sehingga kecepatan terhitung melebihi 60 km/jam. Akibatnya, banyak data GPS yang sebenarnya valid justru dianggap sebagai gps_jump.
   - Solusi: Saya mengubah pergerakan bus agar mengikuti jalur secara bertahap antarhalte, menambahkan batas pemulihan keterlambatan (MAX_RECOVERY_RATIO = 0.2), serta waktu berhenti 90 detik di halte. Setelah diperbaiki, pengujian data bersih tidak lagi menghasilkan kesalahan deteksi gps_jump. Pada pengujian dirty_rate=0.01, seluruh data yang sengaja dibuat bermasalah juga berhasil terdeteksi, yaitu 1.976 dari 1.976 data.
2. **Batas Memori Kontainer Saat Memuat 201.600 Dokumen Sekaligus ke Pandas:**
   - *Kendala:* Memuat seluruh dokumen koleksi MongoDB sekaligus ke satu DataFrame Pandas saat Spark dan Airflow sedang aktif memicu Out-Of-Memory (`exit 137`) di lingkungan Dev Container ±6 GB RAM.
   - *Solusi:* Mempartisi query dan transformasi ETL per `bus_id` (~10.080 baris per iterasi) serta memproyeksikan hanya kolom yang dibutuhkan dari MongoDB, sehingga kebutuhan memori turun drastis tanpa mengubah hasil fakta maupun hitungan kualitas data.

---

## 3. Pembelajaran Utama

   - Saya belajar bahwa dalam membuat data warehouse, pemilihan natural key sangat penting agar data tidak tersimpan berulang ketika proses ETL dijalankan kembali. Hal ini juga membantu menjaga konsistensi data ketika Airflow melakukan retry atau menjalankan proses pemuatan ulang.
   - Saya juga memahami bahwa validasi data GPS tidak cukup hanya dengan memeriksa nilai koordinat. Perlu diperhatikan juga kecepatan kendaraan, jarak antarposisi, waktu pengambilan data, dan urutan pesan yang diterima agar data yang sebenarnya valid tidak salah dianggap sebagai data bermasalah.

