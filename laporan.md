# Laporan Proyek Akhir Pengolahan dan Integrasi Data

**Kelompok:** PID-C-05  
**Topik & Varian:** Topik 4 — *Fleet Telematics*, Varian A — Bus Kota (Malang Raya)  
**Tanggal:** 6 Desember 2026  

## Anggota Kelompok & Pembagian Peran

| Nama Anggota | Peran Utama | Komponen Tanggung Jawab |
|---|---|---|
| Maulana Rheza Saputra | *Ingestion & Streaming* | Simulator 20 bus & injeksi data kotor (`simulator.py`), Mosquitto MQTT, Bridge MQTT→Kafka (`bridge.py`), Apache Kafka, Spark Structured Streaming (`streaming.py`) |
| Surya Ananta | *Domain Route, KPI & Dashboard* | Master data rute/halte/jadwal OSM/OSRM (`mysql-init.sql`), deteksi signature geofence & deviasi (`signature.py`), KPI window 1 & 15 menit (`kpi.py`), Dashboard Flask + Leaflet (`dashboard.py`, `index.html`) |
| Jhons Janner Samuel S | *Storage, Orchestration & Warehouse* | Backfill 7 hari (`backfill.py`), validasi kualitas data (`data_quality.py`), ETL Pandas (`etl.py`), Star Schema PostgreSQL (`src/database/warehouse.sql`, `warehouse.py`), Orkestrasi Airflow DAG (`src/dags/bus_warehouse_etl.py`) |

---

## 1. Arsitektur Sistem End-to-End

Sistem mengintegrasikan jalur pemrosesan *real-time streaming* (1 pesan/detik/bus) dan jalur *batch historical analytics* (backfill 7 hari, 1 pesan/menit/bus) ke dalam satu platform lokal berbasis Docker Compose tanpa layanan cloud berbayar.

```mermaid
flowchart LR
    subgraph Master["Master Data"]
        MySQL[("MySQL 8.4\nroutes, stops,\nroute_stops, bus_schedules")]
    end

    subgraph Ingestion["Simulasi & Ingestion"]
        Sim["Simulator Python\n20 Bus + DirtyDataInjector"]
        MQTT["Mosquitto MQTT\nbuses/+/telemetry"]
        Bridge["Python Bridge\nMQTT -> Kafka"]
        Kafka["Apache Kafka 4.4\nbus-telemetry"]
    end

    subgraph Stream["Stream Processing"]
        Spark["Spark Structured Streaming\nValidasi DQ + Signature + KPI"]
    end

    subgraph Raw["Raw Store"]
        Mongo[("MongoDB 8.0\ntelemetry & backfill_runs")]
        Backfill["Backfill Generator\n7 Hari · 201.600 Pesan"]
    end

    subgraph Batch["Batch Orchestration"]
        Airflow["Airflow 2.10 DAG\npid_c05_bus_warehouse_etl\n+ ETL Pandas"]
    end

    subgraph Analytics["Analytical Store (ADR-0001)"]
        PG[("PostgreSQL 17\nLive Projections +\nStar Schema Warehouse")]
    end

    subgraph UI["Visualisasi"]
        Flask["Flask + Leaflet Dashboard\nReal-time Map, KPI, Alert &\nPerbandingan Rute 7 Hari"]
    end

    MySQL --> Sim
    MySQL --> Spark
    MySQL --> Backfill
    MySQL --> Airflow
    MySQL --> Flask

    Sim -->|JSON 1 msg/dtk/bus| MQTT --> Bridge --> Kafka --> Spark
    Spark -->|Upsert raw| Mongo
    Spark -->|Posisi, Signature, KPI 1/15m, DQ Live| PG

    Backfill -->|Idempotent _id| Mongo
    Mongo -->|Partisi per bus_id| Airflow
    Airflow -->|Upsert Dimensi, Fakta & Laporan DQ Batch| PG

    PG --> Flask
```

### Keputusan Arsitektur Utama
- **Pemisahan penyimpanan operasional, mentah, dan analitik (ADR-0001):** MySQL menyimpan master data referensial (2 koridor, 11 halte unik, 26 urutan kunjungan halte, 20 jadwal armada, dan geometri koridor jalan), MongoDB menyimpan pesan JSON mentah apa adanya (termasuk pesan kotor untuk keperluan audit/pemrosesan ulang), sedangkan PostgreSQL melayani proyeksi *live* sekaligus *data warehouse* berskema bintang (*star schema*).
- ** Batasan Data Simulasi:** Koridor `MLG-01` (Koridor I Hamid Rusdi–Batu, siklus 210 menit, headway 22 menit) dan `MLG-02` (Koridor II Talangagung–Madyopuro, siklus 180 menit, headway 19 menit) menggunakan nama koridor/halte rujukan publik yang di-*snap* ke jaringan jalan OpenStreetMap/OSRM. Koordinat halte, geometri poligon/garis, pembagian 10 bus per rute (total 20 bus), serta profil kemacetan adalah **data simulasi sintetis**, bukan rekaman GPS resmi operator.

---

## 2. Skema Pesan Telematika

Setiap unit bus mengirimkan satu dokumen JSON gabungan (GPS tracker + penghitung penumpang) per interval waktu, baik pada mode *live* (1 pesan/detik/bus) maupun *backfill* historis (1 pesan/menit/bus):

```json
{
  "message_id": "BUS-001-1796515200000000-0",
  "device_id": "GPS-001",
  "device_type": "telematics",
  "vehicle_id": "BUS-001",
  "route_id": "MLG-01",
  "timestamp": "2026-12-06T00:00:00+00:00",
  "data": {
    "lat": -8.02645,
    "lon": 112.644268,
    "speed_kmh": 24.0,
    "heading": 90.0,
    "passengers_in": 3,
    "passengers_out": 1,
    "occupancy": 14
  }
}
```

| Field | Tipe | Rentang / Aturan Valid |
|---|---|---|
| `message_id` | `string` | Kunci stabil unik per pembacaan (`{bus_id}-{epoch_us}-{tick}`) untuk deduplikasi |
| `device_id` | `string` | `GPS-001` s.d. `GPS-020` |
| `device_type` | `string` | `"telematics"` |
| `vehicle_id` | `string` | `BUS-001` s.d. `BUS-020` (10 bus di `MLG-01`, 10 bus di `MLG-02`) |
| `route_id` | `string` | `MLG-01` atau `MLG-02` |
| `timestamp` | `string` (ISO-8601) | Wajib memiliki informasi zona waktu (*timezone-aware*) |
| `data.lat`, `data.lon` | `float` | Lintang `[-90, 90]`, bujur `[-180, 180]`, bukan `null` dan bukan `(0.0, 0.0)`; kecepatan implisit antar-pembacaan valid ≤ 60 km/jam |
| `data.speed_kmh` | `float` | `0.0–60.0` km/jam (`> 1.0` km/jam dihitung bergerak, `<= 1.0` km/jam berhenti) |
| `data.heading` | `float` | `0.0–360.0` derajat |
| `data.passengers_in`, `passengers_out`, `occupancy` | `int` | Bilangan bulat non-negatif; kapasitas bus dibatasi `0–40` penumpang |

---

## 3. Desain Star Schema Data Warehouse

Data warehouse dibangun di PostgreSQL (`src/database/warehouse.sql` dan `src/bus_pipeline/warehouse.py`) dengan **1 tabel fakta** dan **4 tabel dimensi** (ditambah 2 tabel audit ETL & kualitas data batch):

```mermaid
erDiagram
    DIM_ROUTE ||--o{ FACT_STOP_EVENT : "route_key"
    DIM_BUS ||--o{ FACT_STOP_EVENT : "bus_key"
    DIM_STOP ||--o{ FACT_STOP_EVENT : "stop_key"
    DIM_TIME ||--o{ FACT_STOP_EVENT : "time_key"

    DIM_ROUTE {
        int route_key PK
        text route_id UK
        text route_name
        int cycle_duration_minutes
        int stop_count
    }

    DIM_BUS {
        int bus_key PK
        text bus_id UK
        text route_id
        int capacity
        time first_departure_time
        time service_end_time
        int repeat_interval_minutes
    }

    DIM_STOP {
        int stop_key PK
        text stop_id UK
        text stop_name
        float latitude
        float longitude
    }

    DIM_TIME {
        int time_key PK "YYYYMMDDHH (WIB)"
        date full_date
        smallint year
        smallint month
        smallint day
        smallint hour
        smallint day_of_week
        text day_name
        boolean is_weekend
        boolean is_peak_hour
    }

    FACT_STOP_EVENT {
        bigint stop_event_key PK
        text event_natural_key UK "bus_id|route_id|stop_id|scheduled_utc"
        int bus_key FK
        int route_key FK
        int stop_key FK
        int time_key FK
        timestamptz scheduled_time
        timestamptz observed_time
        timestamptz departure_time
        text status "on_time | late | missed"
        boolean is_observed
        boolean is_on_time
        boolean is_late
        boolean is_missed
        int delay_seconds
        int passengers_in
        int passengers_out
        int occupancy
    }
```

### Grain & Strategi Idempotensi
- **Grain Fakta (`fact_stop_event`):** Satu baris merepresentasikan **satu jadwal kunjungan halte** (`sequence > 1`) oleh satu bus pada satu perjalanan terjadwal.
- **Kunci Alami & Upsert Idempoten:** Kolom `event_natural_key` (`{bus_id}|{route_id}|{stop_id}|{scheduled_time_utc}`) menjadi target `ON CONFLICT (event_natural_key) DO UPDATE`. Dimensi juga memakai kunci bisnis unik (`route_id`, `bus_id`, `stop_id`, dan `time_key` jam WIB `YYYYMMDDHH`). Pemuatan ulang oleh Airflow DAG maupun CLI `python -m bus_pipeline.etl` terbukti tidak menggandakan baris fakta (`8.391` baris tetap `8.391` baris setelah dijalankan berulang).

---

## 4. Ringkasan Data Quality (Disisipkan vs. Tertangkap)

Simulator dan generator backfill menyisipkan **4 jenis data kotor** secara deterministik melalui `DirtyDataInjector` (`DIRTY_SEED=42`, `DIRTY_RATE=0.01` atau ~1% per tipe, total ~4%). Baik jalur *streaming* (`streaming.py`) maupun jalur *batch ETL Pandas* (`etl.py`) memakai modul validasi yang sama (`data_quality.py`) dengan *disposition* eksplisit.

### Hasil Evaluasi Batch Backfill 7 Hari (`201.600` Pesan Mentah)

| Jenis Data Kotor | Cara Injeksi Simulator | Aturan Deteksi | Disposition Pipeline | Disisipkan (`injected`) | Tertangkap (`detected`) | Ditangani (`handled`) | Tingkat Tangkapan |
|---|---|---|---|---:|---:|---:|---:|
| `missing_coordinates` | `lat/lon = null` (tick genap) atau `(0.0, 0.0)` (tick ganjil) | `lat/lon` kosong, non-numerik, `(0,0)`, atau di luar batas bumi | `quarantined_missing_coordinates` | 1.986 | 1.986 | 1.986 | **100,00%** |
| `gps_jump` | `lat` digeser `+0,05°` (~5,56 km) | Kecepatan Haversine implisit dari titik valid sebelumnya `> 60,0` km/jam | `excluded_gps_jump` | 1.976 | 1.976 | 1.976 | **100,00%** |
| `duplicate` | Mengirim ulang salinan pesan bersih sebelumnya (ID sama) | `message_id` sudah tercatat pada himpunan pesan yang pernah dilihat | `deduplicated_drop` | 2.004 | 2.004 | 2.004 | **100,00%** |
| `late_out_of_order` | `timestamp` dimundurkan 180 detik (`-3` menit) | Streaming: terlambat `> 120` dtk dari waktu referensi atau `<= last_valid_time`; Batch: `event_time <= last_valid_time` bus | `retained_raw_only_late` | 2.018 | 2.015 | 2.015 | **99,85%** |
| **Total** | **4 mekanisme terkontrol** | **Validasi berurutan per bus** | **Disimpan di raw MongoDB, dicegah merusak state/warehouse** | **7.984** | **7.981** | **7.981** | **99,96%** |

> **Catatan teknis selisih 3 pesan pada `late_out_of_order`:** Pada pemrosesan historis *batch*, kelambatan dinilai dari kemunduran waktu antar-pesan (`event_time <= last_valid_time`) tanpa waktu dinding (*wall-clock*). Sebanyak 3 dari 2.018 injeksi terjadi tepat pada *tick* pembuka saat bus belum memiliki `last_valid_time` sebelumnya, sehingga tetap valid secara urutan kronologis awal. Seluruh `193.619` pesan valid berikutnya diproses bersih menjadi `8.391` fakta kunjungan halte.

---

## 5. Hasil Tantangan Signature Varian A & KPI Streaming

Seluruh aturan tantangan *signature* Varian A diimplementasikan secara deterministik menggunakan jarak Haversine dan geometri segmen koridor (`signature.py`):

1. **Geofencing Halte (Radius 50 m):**
   - Kedatangan (*arrival*) dicatat saat posisi valid bus masuk ke radius `<= 50 m` dari koordinat halte rute yang sedang dilayani (setelah pembacaan inisialisasi pertama).
   - Keberangkatan (*departure*) dicatat saat bus meninggalkan geofence halte tersebut, menghasilkan tepat satu pasang event `arrival` dan `departure` per kunjungan tanpa duplikasi di sekitar batas.
2. **Deteksi Keterlambatan (`late_arrival` > 5 menit) & Halte Terlewat (`missed_stop` > 10 menit):**
   - Waktu tiba dibandingkan terhadap jadwal keberangkatan trip bus ditambah akumulasi `travel_minutes_from_previous` di MySQL.
   - Bila `delay_seconds > 300` (5 menit), diterbitkan alert `late_arrival`.
   - Bila hingga `> 600` detik (10 menit) setelah jadwal tidak ada kedatangan tercatat pada `(stop_id, scheduled_time)`, diterbitkan event `missed` dan alert `missed_stop`. Dalam warehouse, *missed stop* dihitung sebagai **tidak tepat waktu** dan dimasukkan ke penyebut *on-time rate*.
3. **Deteksi Deviasi Koridor (`route_deviation` > 200 m):**
   - Jarak titik GPS ke segmen garis koridor dihitung dalam meter proyeksi lokal. Alert `route_deviation` hanya aktif setelah **2 pembacaan GPS valid berturut-turut** berjarak `> 200 m` dari koridor (mencegah *noise* satu titik), hanya menerbitkan satu alert per ekskursi, dan diselesaikan (`resolved_at`) saat kembali ke dalam koridor `<= 200 m`.
4. **KPI Streaming Window 1 & 15 Menit (`kpi.py`):**
   - Menghitung kecepatan rata-rata armada serta jumlah bus bergerak (`speed_kmh > 1.0`) dan berhenti (`speed_kmh <= 1.0`) pada jendela bergulir 1 menit dan 15 menit di tabel `streaming_window_kpis`, ditampilkan langsung pada dashboard.

---

## 6. Tiga Temuan Berbasis Data (Analisis Warehouse 7 Hari)

Berdasarkan hasil query star schema PostgreSQL atas periode backfill 7 hari (`201.600` pesan mentah, `193.619` pesan valid, `8.391` jadwal kunjungan halte):

### Temuan 1: Kesenjangan Ketepatan Waktu yang Tajam antara Koridor I (`MLG-01`) dan Koridor II (`MLG-02`)

| Koridor | Nama Rute | Jadwal Halte (`scheduled`) | Teramati (`observed`) | Tepat Waktu (`<= 5 mnt`) | Terlambat (`5–10 mnt`) | Terlewat (`> 10 mnt / missed`) | On-Time Rate (termasuk Missed) | Rata-rata Keterlambatan |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **`MLG-01` (Terbaik)** | Trans Jatim Koridor I (Hamid Rusdi–Batu) | 4.177 | 4.097 | 3.885 | 212 | 80 (1,92%) | **93,01%** | **109,9 dtk** |
| **`MLG-02` (Terburuk)** | Trans Jatim Koridor II (Talangagung–Madyopuro) | 4.214 | 3.916 | 2.499 | 1.417 | 298 (7,07%) | **59,30%** | **264,1 dtk** |

- **Interpretasi operasional:** Koridor I (`MLG-01`) memiliki performa jauh lebih andal (**`93,01%`** tepat waktu) dibandingkan Koridor II (`MLG-02`, **`59,30%`** tepat waktu). Koridor II mengalami keterlambatan rata-rata **2,4 kali lebih tinggi** (`264,1` detik vs `109,9` detik) dan jumlah halte terlewat (>10 menit) hampir **3,7 kali lebih banyak** (`298` vs `80` kejadian) akibat jarak antar-shelter yang panjang (`76,0` km pulang-pergi dalam target siklus `180` menit vs `66,5` km dalam `210` menit pada `MLG-01`), sehingga ruang pemulihan jadwal (*schedule slack*) jauh lebih sempit ketika terjadi hambatan lalu lintas.

### Temuan 2: Akumulasi Keterlambatan Memuncak di Titik Balik Tengah Siklus (*Mid-Cycle Bottleneck*)

| Koridor | Kode Halte | Nama Halte / Posisi Siklus | Jadwal | Tepat Waktu | Missed | On-Time Rate | Rata-rata Telat |
|---|---|---|---:|---:|---:|---:|---:|
| `MLG-02` | `TJ2-KAN` | Shelter RSUD Kanjuruhan (awal rute) | 696 | 517 | 11 | 74,28% | 190,9 dtk |
| `MLG-02` | `TJ2-GON` | Shelter Gondanglegi Kulon 1 (awal-tengah) | 719 | 515 | 53 | 71,63% | 217,7 dtk |
| `MLG-02` | `TJ1-HR` | Terminal Hamid Rusdi (masuk kota) | 717 | 370 | 64 | 51,60% | 295,5 dtk |
| `MLG-02` | `TJ1-GOR` | Shelter GOR Ken Arok 1 (jelang titik balik) | 718 | 354 | 78 | 49,30% | 300,3 dtk |
| `MLG-02` | `TJ1-MAD` | **Terminal Madyopuro (titik balik tengah)** | 359 | 161 | 45 | **44,85%** | **322,7 dtk** |
| `MLG-01` | `TJ1-BAT` | **Terminal Batu (titik balik tengah `MLG-01`)** | 354 | 316 | 9 | **89,27%** | **140,9 dtk** |

- **Interpretasi operasional:** Pada kedua koridor, keterlambatan tidak tersebar merata melainkan terakumulasi sepanjang paruh keberangkatan dan mencapai puncaknya di **titik balik tengah siklus**. Di `MLG-02`, ketepatan waktu merosot dari `74,28%` di `TJ2-KAN` menjadi hanya **`44,85%`** di titik balik `TJ1-MAD` (rata-rata terlambat `322,7` detik, melewati ambang alert 5 menit). Pola serupa dalam skala lebih ringan terjadi di titik balik `MLG-01` (`TJ1-BAT`: `89,27%` on-time, rata-rata telat `140,9` detik vs rata-rata rute `109,9` detik). Penambahan waktu jeda singkat (*mid-route layover*) 3–5 menit di Terminal Madyopuro dan Terminal Batu direkomendasikan untuk memutus rambatan keterlambatan ke arah pulang.

### Temuan 3: Distribusi Okupansi Seimbang & Pentingnya Penapisan Data Kotor bagi Metrik Penumpang dan Alert

- Sepanjang 7 hari pada kunjungan halte valid yang teramati, kedua koridor melayani volume naik penumpang yang setara: **`17.251` penumpang naik** pada `MLG-01` (rata-rata okupansi **`16,0` penumpang/bus**) dan **`17.113` penumpang naik** pada `MLG-02` (rata-rata okupansi **`15,8` penumpang/bus**), seluruhnya terjaga dalam rentang kapasitas `0–40` penumpang. Shelter penghubung seperti `TJ2-GON` (`3.322` penumpang naik) dan `TJ2-BUL` (`3.251` penumpang naik) menjadi titik bangkitan tertinggi di Koridor II.
- Tanpa lapisan validasi `data_quality.py`, sebanyak **`1.976` pesan `gps_jump`** (`+0,05°` lintang ≈ `5.560` m dari koridor) akan melampaui ambang deviasi `200 m` dan membanjiri operator dengan alert palsu atau memutus state geofence halte, sementara **`2.004` pesan `duplicate`** akan menggelembungkan hitungan penumpang serta sampel kecepatan. Penapisan eksplisit memastikan **100%** anomali koordinat dan duplikat diisolasi sebelum menyentuh tabel operasional maupun `fact_stop_event`.

---

## 7. Reprodusibilitas & Verifikasi Pengujian

### Struktur Direktori Proyek

Seluruh kode sumber, konfigurasi, skrip startup, dokumentasi rujukan, dan suite pengujian dipusatkan di bawah `src/`, sehingga direktori root `PID-C-05/` tetap ringkas mengikuti format pengumpulan tugas:

```text
PID-C-05/
├── docker-compose.yml       # Orkestrasi 10 layanan core stack
├── README.md                # Panduan menjalankan sistem & troubleshooting
├── laporan.md               # Laporan teknis proyek akhir
├── slides.pdf               # Slide presentasi proyek
├── video-demo.link          # Tautan video demo: https://youtu.be/dcfZoBrTsG0
├── refleksi/                # Berkas refleksi individu per anggota (NIM_Nama.md)
└── src/
    ├── bus_pipeline/        # Simulator, bridge, Spark Streaming, ETL, warehouse, dashboard
    ├── dags/                # Airflow DAG (bus_warehouse_etl.py)
    ├── database/            # Skema & seed SQL MySQL dan PostgreSQL
    ├── docker/              # Custom Dockerfile Airflow & Spark
    ├── docs/                # ADR, panduan demo, status implementasi, SPEC/RUBRIK/TOPIK-4
    ├── mosquitto/           # Konfigurasi broker MQTT
    ├── scripts/             # Skrip bantu startup (start.sh, start.ps1)
    ├── tests/               # 34 unit test & 3 acceptance Compose test
    ├── .env.example         # Contoh konfigurasi variabel lingkungan
    ├── Dockerfile           # Base image layanan Python (bus_pipeline)
    └── requirements.txt     # Daftar library Python
```

### Menjalankan Sistem dari Nol

**Prasyarat lingkungan:**
- Docker Desktop / Docker Engine + Docker Compose aktif dengan alokasi **RAM minimal 6 GB** (pada Windows WSL2, disarankan `memory=6GB` dan `swap=4GB` pada `%USERPROFILE%\.wslconfig` diikuti `wsl --shutdown`).
- Koneksi internet aktif saat run pertama (untuk *pull base image* dan unduhan *package* Kafka oleh Spark).
- Port host bebas: `5000` (Dashboard), `8080` (Airflow), `5432` (PostgreSQL), `1883` (MQTT), `9092` (Kafka), atau dapat diubah melalui variabel di `.env` (`DASHBOARD_PORT`, `AIRFLOW_PORT`, dll.).

```bash
# Opsional: salin konfigurasi contoh (nilai default sudah tersedia di docker-compose.yml)
cp src/.env.example .env

# Jalankan seluruh 10 layanan core stack
docker compose up --build -d

# Alternatif skrip bantu otomatis (cek Docker, buat .env, cek bentrok port, lalu up --build)
./src/scripts/start.sh        # Linux / macOS / WSL / Dev Container
.\src\scripts\start.ps1       # Windows PowerShell
```
- **Dashboard Real-time & Historis:** `http://127.0.0.1:5000` (disarankan memakai `127.0.0.1`, bukan `localhost`; data live 20 bus muncul ±1 menit setelah Spark aktif).
- **Airflow Web UI:** `http://127.0.0.1:8080` (`admin` / `admin`). Pada run pertama, DAG `pid_c05_bus_warehouse_etl` otomatis menjalankan backfill 7 hari (`201.600` pesan) dan ETL Pandas selama ±4–5 menit; selama proses tersebut UI Airflow wajar terasa lambat dan akan responsif kembali setelah status DAG `success`.
- **Pengguna Dev Container:** Buka langsung folder `PID-C-05` agar `.devcontainer/devcontainer.json` otomatis mem-forward port `5000` dan `8080`.
- **Mode hemat RAM (laptop 8 GB):** Bila container restart karena kehabisan RAM (*OOM*) saat backfill awal, jalankan `docker compose stop spark-streaming` sementara sampai DAG Airflow selesai (`docker compose logs --tail 10 airflow` menunjukkan `state=success`), lalu jalankan kembali `docker compose start spark-streaming`.
- **Portabilitas lintas OS:** File `.gitattributes` dan `src/docker/airflow/Dockerfile` memastikan `entrypoint.sh` selalu memakai *line ending* `LF`, `src/database/mysql-init.sql` memakai `SET NAMES utf8mb4;` untuk mencegah kerusakan karakter UTF-8, serta `bridge`, `simulator`, dan `dashboard` berbagi satu image `pid-c-05-app:local`.
- **Menghentikan layanan (tanpa menghapus data):** `docker compose down` (gunakan `docker compose down -v` untuk reset total).

### Ringkasan Pengujian Otomatis
1. **Unit Tests (34 tes — lulus 100%):** menguji pergerakan simulator, injeksi & deteksi 4 jenis data kotor, geofencing 50 m, late arrival, missed stop, route deviation, KPI window 1/15 menit, realisme backfill 7 hari (0 `gps_jump` palsu), star schema & perhitungan on-time rate, transformasi Pandas ETL, struktur/skip/retry DAG Airflow, serta endpoint dashboard historis.
2. **End-to-End Compose Acceptance Tests (`test_live_pipeline.py`, 3 tes — lulus 100%):** menjalankan stack Compose terisolasi, memverifikasi 20 bus aktif dan bergerak, seed MySQL, KPI & DQ streaming, eksekusi otomatis backfill 201.600 pesan + Airflow DAG + Pandas ETL, ketepatan metrik `/api/historical/routes` & `/api/historical/data-quality`, serta idempotensi pemuatan ulang ETL.

---

## 8. Pernyataan Penggunaan AI Generatif

Sesuai kebijakan akademik mata kuliah Pengolahan dan Integrasi Data, kelompok PID-C-05 menyatakan penggunaan alat bantu AI generatif sebagai berikut:

- **Alat yang digunakan:** GitHub Copilot dan Google Antigravity (asisten pengodean AI di lingkungan VS Code Dev Container).
- **Bagian yang dibantu AI:**
  1. Penyusunan *boilerplate* konfigurasi Docker Compose, *healthcheck* antar-layanan, dan penyesuaian lingkungan Dev Container.
  2. Implementasi & penyempurnaan generator backfill 7 hari (`backfill.py`), DDL/upsert star schema PostgreSQL (`src/database/warehouse.sql`, `warehouse.py`), pipeline batch ETL Pandas per partisi bus (`etl.py`), serta orkestrasi DAG Airflow (`src/dags/bus_warehouse_etl.py`).
  3. Penulisan suite pengujian otomatis (`src/tests/test_*.py`) serta penyusunan struktur dokumentasi teknis dan perangkuman tabel metrik pada `laporan.md` dan materi presentasi.
- **Verifikasi oleh anggota kelompok:** Seluruh desain arsitektur, pemilihan 2 koridor Malang Raya, aturan bisnis *signature* Varian A, skenario pengujian Docker Compose, serta validasi kebenaran angka dari database telah diperiksa, dijalankan ulang, dan dipahami oleh masing-masing anggota sesuai pembagian komponen tanggung jawab untuk dipertanggungjawabkan pada sesi demo dan tanya jawab.
