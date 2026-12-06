# Refleksi Individu

## Identitas dan peran

- **Nama:** JHONS JANNER SAMUEL S
- **NIM:** 245150301111009
- **Komponen/peran:** Eksekutor — storage, ETL, kualitas data, Airflow, dan warehouse

## Kontribusi yang dikerjakan

Ruang lingkup berdasarkan pembagian tugas kelompok; lengkapi dengan hasil yang benar-benar dikerjakan:

- Menyiapkan penyimpanan data mentah di MongoDB serta data rute, halte, dan jadwal di MySQL.
- Membuat ETL Pandas dan pemeriksaan kualitas data.
- Mengatur DAG Airflow dan memuat data ke data warehouse berbentuk star schema.
- Menyiapkan query historis untuk membandingkan kinerja rute selama tujuh hari.

Bukti implementasi yang relevan: [raw_telemetry.py](../src/storage/mongodb/raw_telemetry.py), [schema.sql MySQL](../src/storage/mysql/schema.sql), [telemetry.py](../src/storage/etl/telemetry.py), [telemetry_batch.py](../src/airflow/dags/telemetry_batch.py), [schema.sql PostgreSQL](../src/storage/postgresql/schema.sql), [loader.py](../src/storage/postgresql/loader.py), dan [route_performance.sql](../src/storage/postgresql/queries/route_performance.sql). Ringkasan pekerjaan dan batas verifikasi yang tercatat tersedia di [log_jhons.md](../src/docs/contributions/log_jhons.md). Tambahkan perubahan atau commit yang sesuai dengan pekerjaan pribadi.

## Kendala dan penyelesaian

> Lengkapi sendiri berdasarkan pengalaman pribadi, termasuk kendala yang ditemui, langkah penyelesaian, dan hasilnya.

## Pembelajaran

> Lengkapi sendiri berdasarkan pengalaman: konsep yang dipahami dan hal yang masih perlu diperdalam.

## Verifikasi

> Catat pengujian atau demonstrasi yang benar-benar dijalankan. Bedakan hasil unit test dari integrasi database, acceptance Compose, atau backfill penuh.
