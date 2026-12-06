# Status Implementasi dan Alur Lanjutan

Pembaruan: 6 Desember 2026  
Proyek: PID-C-05, Topik 4 Varian A — Bus Kota

## Ringkasan

Seluruh komponen teknis core stack (live streaming maupun batch historis) sudah
terimplementasi dan terverifikasi lewat tes unit maupun acceptance test Docker
Compose end-to-end:

- **Jalur live:** simulator 20 bus -> MQTT -> bridge -> Kafka -> Spark Structured
  Streaming -> MongoDB (`telemetry`) dan PostgreSQL (`current_positions`,
  `stop_events`, `signature_alerts`, `streaming_window_kpis`,
  `data_quality_counts`).
- **Jalur batch:** backfill deterministik 7 hari (`201.600` pesan) -> MongoDB ->
  ETL Pandas per partisi bus + laporan data quality batch -> star schema
  PostgreSQL (`dim_route`, `dim_bus`, `dim_stop`, `dim_time`,
  `fact_stop_event`), diorkestrasi oleh DAG Airflow terjadwal
  (`pid_c05_bus_warehouse_etl`) dan ditampilkan pada dashboard Flask + Leaflet.

Tes terakhir yang dijalankan: **34 tes unit lulus** dan **3 acceptance test
Compose lulus** (`Ran 3 tests in 356.8s — OK`). Lihat bagian
[Verifikasi](#verifikasi).

Artefak pengumpulan akhir sudah disiapkan di repo: [laporan.md](../../laporan.md),
[slides.pdf](../../slides.pdf), draf refleksi per anggota di [refleksi/](../../refleksi),
serta panduan rekaman di [src/docs/demo-video-guide.md](demo-video-guide.md). Yang
masih perlu dilengkapi secara manual oleh tim sebelum pengumpulan final:
mengganti placeholder `NIM_` pada nama dan isi berkas `refleksi/`, merekam
`video-demo.mp4` (atau tautan `video-demo.link`), serta melakukan commit Git per
anggota. Estimasi progres kelengkapan proyek saat ini sekitar **92%** (kisaran
90–95%).

## Alur sistem saat ini

```text
Jalur live
  Simulator (20 bus, 1 pesan/detik, data kotor 1% per tipe)
    -> MQTT -> bridge -> Kafka -> Spark Structured Streaming
         |-> MongoDB: raw telemetry (koleksi telemetry)
         |-> PostgreSQL: posisi terkini, signature, KPI window, data_quality_counts

Jalur batch (diorkestrasi Airflow, DAG pid_c05_bus_warehouse_etl)
  ensure_warehouse_schema -> ensure_backfill_data -> run_pandas_etl
    -> verify_warehouse_idempotency
  backfill.py -> MongoDB (telemetry + backfill_runs)
  etl.py: MongoDB (per partisi bus) + master data MySQL -> validasi Pandas
    -> star schema PostgreSQL + batch_data_quality_reports

MySQL: rute, geometri, halte, urutan halte, jadwal (master data)
Flask + Leaflet: posisi, KPI live, event/alert, halte, jalur rute,
                 perbandingan rute 7 hari, ringkasan data quality live vs batch
```

## Yang sudah dikerjakan dan terverifikasi

### Master data, simulator, dan streaming

- **Master data:** dua rute (`MLG-01`, `MLG-02`), 11 halte unik, 26 kunjungan
  halte berurutan, dan jadwal untuk 20 bus di
  [mysql-init.sql](../database/mysql-init.sql). Geometri pulang-pergi dibentuk
  dari waypoint OSM/OSRM.
- **Simulator dan ingestion live:** 20 bus mengirim pesan JSON setiap detik ke
  MQTT; bridge meneruskan ke Kafka. Spark menyimpan raw telemetry ke MongoDB
  (indeks `message_id` dibuat otomatis) dan memperbarui posisi terkini di
  PostgreSQL.
- **Signature Varian A:** event tiba/berangkat pada geofence 50 m, alert
  keterlambatan > 5 menit, missed-stop > 10 menit tanpa kedatangan, dan alert
  deviasi rute > 200 m setelah dua pembacaan GPS valid berturut-turut.
- **KPI streaming:** window 1 dan 15 menit (kecepatan rata-rata, jumlah bus
  bergerak > 1 km/jam dan berhenti ≤ 1 km/jam) di `streaming_window_kpis`.
- **Data kotor dan validasi streaming:** injeksi deterministik (`DIRTY_SEED=42`,
  `DIRTY_RATE=0.01`) untuk `missing_coordinates`, `gps_jump`, `duplicate`,
  `late_out_of_order`; validasi lewat `data_quality.py` dengan disposition
  eksplisit; hitungan injected/detected/handled di `data_quality_counts`.

### Backfill, star schema, ETL Pandas, Airflow, dan dashboard historis

- **Backfill 7 hari mulus & deterministik** ([backfill.py](../bus_pipeline/backfill.py)):
  - Default 7 hari, 1 pesan/menit/bus (`201.600` pesan), memakai
    `DirtyDataInjector` dan katalog MySQL dengan kontrak pesan live.
  - Menggunakan timeline kontinu per kunjungan halte (dwell 90 detik di titik
    vertex halte dengan pencocokan urutan DP dan batas pemulihan kecepatan
    `MAX_RECOVERY_RATIO = 0.2`) sehingga kecepatan implisit antar-sampel tidak
    pernah melampaui 60 km/jam (0 `gps_jump` palsu pada data bersih).
  - Disimpan idempoten ke MongoDB (`_id` deterministik per `run_tag/tick/idx`,
    indeks `message_id`, `vehicle_id`, `ingest_seq`, `backfill_run`) beserta
    metadata `injected_counts` di koleksi `backfill_runs`.
- **Star schema PostgreSQL** ([warehouse.sql](../database/warehouse.sql),
  [warehouse.py](../bus_pipeline/warehouse.py)):
  - Fakta `fact_stop_event` (grain: satu kunjungan halte terjadwal per
    `bus_id|route_id|stop_id|scheduled_time`); dimensi `dim_route` (2 baris),
    `dim_bus` (20 baris), `dim_stop` (11 baris), `dim_time` (jam WIB); tabel
    audit `etl_batch_runs` dan `batch_data_quality_reports`.
  - Upsert idempoten dengan `ON CONFLICT (event_natural_key) DO UPDATE`.
- **ETL Pandas hemat memori** ([etl.py](../bus_pipeline/etl.py)):
  - Memproses partisi per `bus_id` (~10.080 baris per DataFrame, bukan 201.600
    baris sekaligus) sehingga aman dijalankan bersamaan dengan Spark dan Airflow
    pada lingkungan devcontainer ±6 GB tanpa OOM.
  - Secara default memproses dokumen `source="backfill"` ketika `backfill_runs`
    tersedia (dapat menyertakan live via `ETL_INCLUDE_LIVE=true`), sehingga
    metrik historis 7 hari dan perbandingan `injected` vs `detected` batch
    tetap bersih serta deterministik.
- **Angka 7 hari terverifikasi** (`seed=42`, `dirty_rate=0.01`, `8.391` fakta):
  - **Performa rute:**
    - `MLG-01` (rute terbaik): `4.177` terjadwal, `4.097` observed (`3.885`
      tepat waktu, `212` terlambat), `80` missed, **on-time rate `93,01%`**,
      rata-rata keterlambatan **`109,9` detik**.
    - `MLG-02` (rute terburuk): `4.214` terjadwal, `3.916` observed (`2.499`
      tepat waktu, `1.417` terlambat), `298` missed, **on-time rate `59,30%`**,
      rata-rata keterlambatan **`264,1` detik**.
  - **Batch Data Quality (`injected` vs `detected` = `handled`):**
    - `missing_coordinates`: `1.986` vs `1.986` (`quarantined_missing_coordinates`)
    - `gps_jump`: `1.976` vs `1.976` (`excluded_gps_jump`)
    - `duplicate`: `2.004` vs `2.004` (`deduplicated_drop`)
    - `late_out_of_order`: `2.018` vs `2.015` (`retained_raw_only_late`; 3
      pesan terjadi pada menit awal sebelum `last_valid_time` bus terbentuk)
- **Airflow** ([src/dags/bus_warehouse_etl.py](../dags/bus_warehouse_etl.py),
  [src/docker/airflow](../docker/airflow)): layanan `airflow` di Compose
  (`http://127.0.0.1:8080`, default `admin`/`admin`), jadwal `@daily`,
  `retries=2`, `retry_delay=2 menit`, auto-trigger saat startup.
- **Dashboard & API:** `/api/positions`, `/api/signature`, `/api/stops`,
  `/api/routes`, `/api/data-quality`, `/api/kpis`, `/api/historical/routes`, dan
  `/api/historical/data-quality`.

### Batasan data yang perlu dipertahankan dalam dokumentasi

- Rute dan koordinat halte merupakan waypoint/geometri simulasi berbasis
  OSM/OSRM, bukan trase lengkap atau koordinat resmi operator.
- Peta memakai tile OpenStreetMap dari internet; daftar bus tetap tersedia
  bila tile tidak dapat dimuat.
- Headway, pembagian 10 bus per rute, dan profil keterlambatan backfill adalah
  nilai simulasi, bukan jadwal, armada, atau rekaman operasional resmi.

## Verifikasi

| Cakupan | Perintah | Hasil terakhir |
|---|---|---|
| Unit (34 tes) | `python -m unittest src/tests/test_simulator.py src/tests/test_signature.py src/tests/test_dirty_data.py src/tests/test_kpi_and_missed_stop.py src/tests/test_backfill.py src/tests/test_warehouse.py src/tests/test_etl.py src/tests/test_airflow_dag.py src/tests/test_dashboard.py -v` | OK (34 tes) |
| Acceptance Compose (3 tes) | `python -m unittest discover -s src/tests -p "test_live_pipeline.py" -v` | OK (3 tes, 356,8 dtk) |

Acceptance Compose memverifikasi: 20 bus live tampil dan posisi maju; master
data MySQL; KPI 1/15 menit dan DQ live; backfill `201.600` pesan di MongoDB;
star schema (`dim_route=2`, `dim_bus=20`, `dim_stop=11`, `fact_stop_event>0`);
`/api/historical/routes` menempatkan `MLG-01` terbaik (>75% on-time) dan
`MLG-02` terburuk dengan `observed + missed == scheduled`;
`/api/historical/data-quality` melaporkan `detected == injected` untuk
`missing_coordinates`, `gps_jump`, dan `duplicate`; DAG Airflow sukses; serta
eksekusi ulang `python -m bus_pipeline.etl` saat layanan live tetap menyala
bersifat idempoten (jumlah fakta tidak bertambah).

## Gap tersisa

| Area | Kondisi sekarang | Yang perlu diselesaikan |
|---|---|---|
| Pembaruan volume lama | Jika volume MongoDB lama sudah berisi `backfill_runs` (`7d-backfill`) dari model gerak lama, task Airflow `ensure_backfill_data` akan melewatkan regenerasi kecuali diminta ulang. | Jalankan `FORCE_BACKFILL=true docker compose up --build` satu kali jika masih memakai volume lama agar data backfill diperbarui ke model mulus terbaru. |
| Pengujian retry Airflow | `test_airflow_dag.py` sudah menguji konfigurasi DAG, skip idempoten saat backfill sudah ada, dan pemulihan otomatis pada percobaan ke-2 setelah error transien. | Selesai di tingkat unit test. |
| Riwayat commit Git | Pastikan kontribusi tiap anggota terekam jelas pada riwayat commit sesuai syarat rubrik. | Commit per anggota sesuai pembagian komponen di [SPEC.md](SPEC.md). |
| Finalisasi pengumpulan | [laporan.md](../../laporan.md), [slides.pdf](../../slides.pdf) (8 slide 16:9), dan 3 berkas di [refleksi/](../../refleksi) sudah tersedia (NIM Maulana Rheza Saputra sudah diisi). | 1) Ganti `NIM_` & `[ISI_NIM_ANDA]` pada 2 berkas refleksi tersisa (Jhons & Surya); 2) Rekam `video-demo.mp4` / `video-demo.link` (≤ 5 menit) mengikuti [src/docs/demo-video-guide.md](demo-video-guide.md). |

## Cara melanjutkan dan menjaga data

- Prasyarat: alokasi RAM Docker/WSL2 minimal **6 GB** (dengan swap 4 GB di Windows `.wslconfig`), internet aktif saat run pertama, dan port `5000`/`8080`/`5432`/`1883`/`9092` bebas (atau disesuaikan lewat `.env`).
- Demo manual: dari root repo jalankan `./src/scripts/start.sh` (Linux/macOS/WSL/Dev Container), `.\src\scripts\start.ps1` (Windows PowerShell), atau langsung `docker compose up --build -d` (tambahkan `FORCE_BACKFILL=true` satu kali bila volume MongoDB lama masih menyimpan backfill versi sebelumnya).
  - Dashboard: `http://127.0.0.1:5000` (disarankan memakai `127.0.0.1`, bukan `localhost`)
  - Airflow: `http://127.0.0.1:8080` (`admin` / `admin`; tunggu ±4–5 menit pada run pertama hingga backfill 7 hari & ETL selesai)
  - Jika RAM laptop terbatas (8 GB total) dan Airflow/Spark restart karena OOM saat backfill awal, jalankan `docker compose stop spark-streaming` sementara sampai DAG Airflow selesai (`state=success`), lalu `docker compose start spark-streaming`.
  - Hentikan dengan `docker compose down` (tanpa `-v` agar volume tetap aman).
- Peningkatan portabilitas lintas OS yang sudah diterapkan: `SET NAMES utf8mb4;` pada [src/database/mysql-init.sql](../database/mysql-init.sql), `.gitattributes` + pembersihan CRLF di [src/docker/airflow/Dockerfile](../docker/airflow/Dockerfile), shared app image `pid-c-05-app:local` dan port configurable di [docker-compose.yml](../../docker-compose.yml), serta skrip bantu [start.sh](../scripts/start.sh) dan [start.ps1](../scripts/start.ps1).
- Untuk menjalankan acceptance Compose (`test_live_pipeline.py`), pastikan demo
  manual sedang berhenti agar port `5000` tidak bentrok.

## Prompt handoff untuk AI berikutnya

```text
Kamu melanjutkan proyek PID-C-05, Topik 4 Varian A (Bus Kota) di workspace
devcontainer. Baca src/docs/CONTEXT.md, src/docs/adr/0001-postgresql-analytics-store.md,
src/docs/implementation-status.md, README.md, src/docs/TOPIK-4.md, src/docs/RUBRIK.md, dan src/docs/SPEC.md
terlebih dahulu, serta periksa git status tanpa menghapus perubahan/volume.

Seluruh komponen teknis core stack (live streaming + backfill 7 hari mulus +
ETL Pandas per partisi bus + star schema PostgreSQL + DAG Airflow + dashboard
historis) sudah selesai dan lulus 32 unit test serta 3 acceptance test Compose
(test_live_pipeline.py).

Fokus pekerjaan tersisa adalah penyiapan artefak akhir sesuai README.md dan
RUBRIK.md:
1. laporan.md (arsitektur 2 koridor MLG-01 & MLG-02, skema pesan, star schema,
   tabel data quality injected vs detected, hasil signature Varian A, minimal
   3 temuan berbasis data dari angka terverifikasi di implementation-status.md,
   serta pernyataan penggunaan AI).
2. Kerangka/materi slides.pdf dan skenario video demo (maksimal 5 menit).
3. Template atau draf refleksi/NIM_Nama.md per anggota sesuai pembagian peran
   di SPEC.md.
```
