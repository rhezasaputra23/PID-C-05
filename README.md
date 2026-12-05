# Proyek Akhir Pengolahan dan Integrasi Data

Kelompok ini mengerjakan PID-C-05 dengan Topik 4 — Fleet Telematics, Varian A — Bus Kota.

Proyek kelompok penutup mata kuliah PID. Selama 10 minggu Anda telah mempelajari MySQL, MongoDB, ETL-Pandas, data quality, data warehouse, Airflow, batch dan stream processing, Kafka, IoT-Kafka, dan Spark. Proyek ini menggabungkan **seluruh materi tersebut** menjadi satu _pipeline_ data _end-to-end_ untuk sistem siber-fisik.

## Ketentuan Umum

- Kelompok terdiri dari **3–4 mahasiswa**.
- Terdapat **5 topik**, masing-masing dengan **Varian A dan Varian B**. Setiap kelompok mengerjakan satu varian sesuai pemetaan dosen.
- Semua data berasal dari **simulator Python buatan kelompok sendiri**. Tidak memakai perangkat keras fisik.
- Seluruh sistem berjalan **lokal dengan Docker Compose** tanpa layanan cloud berbayar dan harus dapat dijalankan ulang di komputer dosen.
- Dua kelompok pada topik yang sama mengerjakan varian berbeda dan **wajib membangun simulator serta kode masing-masing**.

## Daftar Topik

| No  | Topik                                                  | Varian A              | Varian B              |
| --- | ------------------------------------------------------ | --------------------- | --------------------- |
| 1   | [Smart Building Energy](TOPIK-1.md)                    | Gedung perkantoran    | Rumah sakit           |
| 2   | [Industrial Predictive Maintenance](TOPIK-2.md)        | Lini produksi CNC     | Stasiun pompa air     |
| 3   | [Smart Greenhouse / Precision Agriculture](TOPIK-3.md) | Greenhouse hidroponik | Irigasi lahan terbuka |
| 4   | [Fleet Telematics](TOPIK-4.md)                        | Bus kota              | Truk logistik         |
| 5   | [Data Center / Network Telemetry](TOPIK-5.md)          | Rak server            | Jaringan kampus       |

## Pemetaan Kelompok

Diisi oleh dosen.

| Topik                                 | Varian A   | Varian B   |
| ------------------------------------- | ---------- | ---------- |
| 1 — Smart Building Energy             | PID-C-\_\_ | PID-C-\_\_ |
| 2 — Industrial Predictive Maintenance | PID-C-\_\_ | PID-C-\_\_ |
| 3 — Smart Greenhouse / Agriculture    | PID-C-\_\_ | PID-C-\_\_ |
| 4 — Fleet Telematics                  | PID-C-\_\_ | PID-C-\_\_ |
| 5 — Data Center / Network Telemetry   | PID-C-\_\_ | PID-C-\_\_ |

## Core Stack (Wajib untuk Semua Topik)

```text
Simulator Python ──MQTT──▶ Bridge ──▶ Kafka ──▶ Spark Structured Streaming ──▶ Alert + agregat real-time
                                         │                                          │
                                         ▼                                          ▼
                                   MongoDB (raw)                              Dashboard
                                         │                                 (Grafana / Flask)
                                         ▼                                          ▲
  MySQL (master data) ──▶ Airflow DAG: ETL Pandas + data quality ──▶ Data warehouse (star schema)
```

| Komponen          | Ketentuan                                                             | Modul rujukan                    |
| ----------------- | --------------------------------------------------------------------- | -------------------------------- |
| Simulator         | Python, publish JSON ke MQTT, menyisipkan data kotor                  | `src/bus_pipeline/simulator.py`  |
| Ingestion         | MQTT → Kafka (bridge)                                                 | `src/bus_pipeline/bridge.py`     |
| Stream processing | Spark Structured Streaming: agregasi _windowed_ dan alert real-time   | `src/bus_pipeline/streaming.py`  |
| Raw storage       | MongoDB menyimpan pesan mentah                                        | `src/storage/mongodb/`           |
| Master data       | MySQL menyimpan data referensi rute dan jadwal                        | `src/storage/mysql/`             |
| Batch ETL         | Pandas dengan pemeriksaan dan penanganan data quality                 | `src/storage/etl/`               |
| Orkestrasi        | Airflow DAG terjadwal untuk ETL dan pemuatan warehouse                | `src/airflow/`                   |
| Data warehouse    | Star schema PostgreSQL                                                | `src/storage/postgresql/`        |
| Dashboard         | Flask real-time/historis dan Grafana                                  | `src/bus_pipeline/dashboard.py`, `src/dashboard/grafana/` |

## Menjalankan seluruh sistem dengan Docker Compose

`docker-compose.yml` menyalakan seluruh stack: MySQL, MongoDB, PostgreSQL,
Grafana, Airflow, Mosquitto, Kafka, simulator 20 bus, bridge MQTT-Kafka,
Spark Structured Streaming, dan dashboard Flask. Skema database diterapkan
saat volume baru dibuat dan master data rute dimuat ke MySQL.

```powershell
if (-not (Test-Path .env)) { Copy-Item src/.env.example .env }
docker compose up --build -d
docker compose ps
```

Jika `.env` sudah ada, jangan menimpanya. Pastikan variabel yang baru
diperlukan dari `src/.env.example` tersedia; kredensial contoh hanya untuk lokal.
Airflow tersedia di `http://localhost:18080` (default `airflow` /
`change-me`), dashboard Flask di `http://localhost:5001`, dan Grafana di
`http://localhost:3000` (user `admin`). Port host MySQL dan MongoDB default
masing-masing `13306` dan `27117`; antar-container tetap menggunakan port
internal standar.

## Pipeline streaming dan dashboard

Dashboard Flask menyediakan API di
`/api/positions`, `/api/kpis`, `/api/alerts`, dan `/api/routes/performance`.
Simulator berjalan pada satu pesan per bus per detik. Rate injeksi awal 1%
untuk masing-masing jenis data kotor dan dapat diubah melalui
`INJECT_MISSING_RATE`, `INJECT_GPS_JUMP_RATE`, `INJECT_DUPLICATE_RATE`, dan
`INJECT_LATE_RATE` di `.env`. Ubah `SIMULATOR_SEED` untuk memilih seed lain.
Koleksi `data_quality_manifests` di MongoDB diperbarui dengan run ID dan jumlah
injeksi untuk jendela UTC harian; DAG harian membaca manifest setelah jendelanya
selesai.

Untuk membuat tujuh hari histori, pastikan seluruh stack streaming aktif, lalu
jeda simulator live dan jalankan mode backfill. Mode ini menghasilkan 20 pesan
per menit simulasi untuk tiap hari, tujuh manifest UTC harian, dan 201.600 pesan
dasar sebelum injeksi duplikat. Kecepatan simulasi dapat diatur melalui
`BACKFILL_TICK_SECONDS` (default 0,1 detik per menit simulasi):

```powershell
docker compose stop simulator
docker compose run --rm -e SIMULATOR_MODE=backfill simulator
docker compose up -d simulator
```

Setelah tiap jendela UTC selesai, jalankan DAG `telemetry_batch_to_warehouse`
untuk tanggal tersebut melalui Airflow. DAG dibuat paused; untuk backfill manual,
berikan `window_start` dan `window_end` pada konfigurasi DAG run sesuai manifest
di MongoDB. Filter `run_id` dan waktu jadwal mengikat telemetry, stop visits, dan alerts ke
manifest harian yang sama. Backfill berdurasi tujuh hari dapat diubah dengan
`SIMULATOR_BACKFILL_DAYS`; gunakan `SIMULATOR_TERMINAL_DWELL_SECONDS` untuk
mengatur waktu berhenti di tiap terminal.

Untuk menghentikan layanan tanpa menghapus data:

```powershell
docker compose down
```

Acceptance Compose untuk alur streaming memakai project dan volume terpisah,
serta menguji 20 posisi, rekaman mentah, KPI Spark, dan halaman dashboard:

```powershell
python -m unittest discover -s src\tests -v
```

Data mentah tetap tersimpan di MongoDB. Dashboard tetap menampilkan kartu status
bus jika peta atau tile OpenStreetMap tidak dapat dimuat. Data stop yang tersedia
saat ini terbatas pada lima terminal, sehingga hasil ketepatan rute belum
mencakup halte perantara.

Port database hanya dipublikasikan ke komputer lokal. Data disimpan dalam
named volumes Docker dan tetap ada setelah container dihentikan. Jangan
gunakan kredensial contoh untuk deployment selain lokal. DAG Airflow dibuat
dalam keadaan paused dan hanya dapat memproses jendela yang memiliki manifest
lengkap di koleksi MongoDB `data_quality_manifests`; formatnya dijelaskan di
[panduan ETL](src/storage/etl/README.md). Layanan streaming membuat manifest harian;
untuk backfill, trigger DAG secara manual untuk setiap jendela UTC yang tersedia.

## Skala Minimum

- Minimal **20 perangkat simulasi**.
- Laju sekitar **1 pesan per detik per perangkat**.
- Minimal **7 hari data historis** hasil _backfill_ untuk warehouse dan DAG.
- Minimal **3 jenis data kotor** yang disisipkan simulator secara sengaja dan terkontrol (persentase dapat diatur), dipilih dari:
  - nilai hilang (_missing_/`null`)
  - pesan duplikat
  - nilai di luar rentang fisik (_out-of-range_)
  - pesan terlambat atau tidak berurutan (_late/out-of-order_)
  - format tidak konsisten (satuan, huruf besar-kecil, format waktu)

Pipeline wajib **mendeteksi, melaporkan, dan menangani** setiap jenis data kotor tersebut. Laporan harus menyebutkan berapa yang disisipkan dan berapa yang tertangkap.

## Tantangan Signature

Setiap varian memiliki satu **tantangan signature** khas domain (lihat berkas topik). Tantangan ini dikerjakan dengan metode **berbasis aturan atau statistik** (ambang batas, z-score, rata-rata bergerak, tren linear). Model machine learning bersifat **opsional sebagai bonus**.

## Milestone

Setiap milestone diperiksa dengan daftar _pass/fail_.

| Minggu | Milestone    | Item yang diperiksa                                                                                                                                          |
| ------ | ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| W1     | Proposal     | 1. Diagram arsitektur · 2. Daftar perangkat dan skema pesan · 3. Pembagian peran · 4. Varian yang dikerjakan                                                 |
| W3     | Checkpoint 1 | 1. Simulator publish ke MQTT → Kafka · 2. Spark streaming menghasilkan agregat _windowed_ · 3. Data mentah masuk MongoDB                                     |
| W5     | Checkpoint 2 | 1. Airflow DAG menjalankan ETL dengan data quality · 2. Warehouse star schema terisi · 3. Dashboard real-time dan historis · 4. Tantangan signature berjalan |
| W6     | Final        | 1. Demo penuh · 2. Laporan · 3. Slide dan video demo · 4. Refleksi individu                                                                                  |

## Pembagian Peran (Disarankan)

| Peran                        | Tanggung jawab utama                               |
| ---------------------------- | -------------------------------------------------- |
| Ingestion & Streaming        | Simulator, MQTT, Kafka, Spark Structured Streaming |
| Storage & Warehouse          | MongoDB, MySQL, desain dan pemuatan star schema    |
| Orchestration & Data Quality | Airflow DAG, ETL Pandas, pemeriksaan data quality  |
| Dashboard & Integration      | Dashboard, Docker Compose, integrasi end-to-end    |

Untuk kelompok 3 orang, dua peran boleh digabung. Peran bersifat saran, tetapi **setiap anggota wajib memiliki minimal satu komponen** yang terlihat dari riwayat commit Git.

Catatan pengerjaan JHONS: [src/docs/contributions/log_jhons.md](src/docs/contributions/log_jhons.md).

## Berkas yang Dikumpulkan

```text
PID-C-05/
├── docker-compose.yml
├── README.md
├── SPEC.md                  # spesifikasi proyek
├── RUBRIK.md                # rubrik penilaian
├── TOPIK-4.md               # ketentuan topik yang dipilih
├── laporan.md
├── slides.pdf
├── video-demo.link
├── refleksi/
│   ├── TEMPLATE.md
│   └── NIM_Nama.md           # satu refleksi yang ditulis sendiri per anggota
└── src/
    ├── airflow/              # DAG, image, dan konfigurasi Airflow
    ├── bus_pipeline/         # simulator, bridge, Spark, dashboard Flask
    ├── dashboard/            # Grafana dan aset peta
    ├── data/routes/          # rute, halte, jadwal, dan geometri
    ├── deployment/compose/   # overlay Compose untuk live dan acceptance
    ├── docker/spark/         # image Spark
    ├── docs/                 # arsitektur, keputusan, dan dokumen proyek
    ├── mosquitto/            # konfigurasi MQTT
    ├── storage/              # MongoDB, MySQL, ETL, PostgreSQL/warehouse
    ├── tests/
    ├── .env.example
    ├── Dockerfile.live
    ├── generate_route_paths.py
    └── requirements-live.txt
```

`laporan.md` minimal memuat: diagram arsitektur, skema pesan, star schema, ringkasan data quality (disisipkan vs. tertangkap), hasil tantangan signature, tiga temuan berbasis data, dan pernyataan penggunaan AI.

Folder aplikasi, data, konfigurasi, dan pengujian berada di bawah `src/`.
Dokumen acuan (`SPEC.md`, `RUBRIK.md`, `TOPIK-4.md`, `AGENTS.md`, `CONTEXT.md`)
tetap di root agar mudah ditemukan. File konfigurasi Git/Docker juga tetap di
root; `.env` lokal tidak dikumpulkan. Draf laporan dan
bahan presentasi/demo ada di [laporan.md](laporan.md),
[src/docs/slides-outline.md](src/docs/slides-outline.md), dan
[src/docs/video-demo.md](src/docs/video-demo.md). Isi `slides.pdf`, tautan
video, serta refleksi pribadi setelah materi final dan hasil runtime tersedia.

Jangan mengumpulkan volume database, virtual environment, atau kata sandi pribadi. Gunakan `src/.env.example` untuk kredensial.

## Kebijakan AI Generatif

AI generatif **boleh digunakan dengan pengungkapan**. Cantumkan di `laporan.md` bagian mana yang dibantu AI dan alat apa yang dipakai. Setiap anggota harus mampu menjelaskan komponen miliknya saat sesi tanya jawab; ketidakmampuan menjelaskan memengaruhi nilai kontribusi individu.

## Penilaian

Lihat [RUBRIK.md](RUBRIK.md).
