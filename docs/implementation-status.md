# Status Implementasi dan Alur Lanjutan

Pembaruan: 6 Desember 2026  
Proyek: PID-C-05, Topik 4 Varian A — Bus Kota

## Ringkasan

Seluruh komponen core stack kini ada dan berjalan lewat Docker Compose:
simulator 20 bus -> MQTT -> bridge -> Kafka -> Spark Structured Streaming ->
MongoDB (raw) dan PostgreSQL (live), ditambah jalur batch: backfill 7 hari ->
MongoDB -> ETL Pandas -> star schema PostgreSQL, diorkestrasi DAG Airflow, dan
ditampilkan di dashboard Flask (live + historis).

Tes terakhir yang dijalankan: 30 tes unit lulus dan 3 acceptance test Compose
lulus (`Ran 3 tests ... OK`, ±5 menit). Lihat bagian [Verifikasi](#verifikasi).

Proyek **belum siap dikumpulkan**:

1. Artefak akhir (`laporan.md`, `slides.pdf`, video demo, `refleksi/`) belum ada.
2. Angka historis (on-time rate, missed stop, hitungan data quality batch)
   **belum ditinjau kewajarannya** dan belum boleh dipakai sebagai temuan laporan
   (lihat [Gap tersisa](#gap-tersisa)).

Estimasi progres implementasi terhadap seluruh kriteria kelengkapan proyek
sekitar **65%** (kisaran 60–70%). Ini perkiraan checklist teknis, bukan nilai
akhir; progres milestone dan kontribusi individu tidak dapat dinilai hanya dari
kondisi repo.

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
  etl.py: MongoDB + master data MySQL -> validasi Pandas -> star schema PostgreSQL

MySQL: rute, geometri, halte, urutan halte, jadwal (master data)
Flask + Leaflet: posisi, KPI live, event/alert, halte, jalur rute,
                 perbandingan rute 7 hari, ringkasan data quality live vs batch
```

## Yang sudah dikerjakan

### Master data, simulator, dan streaming

- **Master data:** dua rute (`MLG-01`, `MLG-02`), 11 halte unik, 26 kunjungan
  halte berurutan, dan jadwal untuk 20 bus di
  [mysql-init.sql](../database/mysql-init.sql). Geometri pulang-pergi dibentuk
  dari waypoint OSM/OSRM.
- **Simulator dan ingestion live:** 20 bus mengirim pesan JSON setiap detik ke
  MQTT; bridge meneruskan ke Kafka. Spark menyimpan raw telemetry ke MongoDB
  (indeks `message_id` dibuat agar upsert tidak melakukan full scan) dan
  memperbarui posisi terkini di PostgreSQL.
- **Signature Varian A:** event tiba/berangkat pada geofence 50 m, alert
  keterlambatan > 5 menit, missed-stop > 10 menit tanpa kedatangan, dan alert
  deviasi rute > 200 m setelah dua pembacaan GPS valid berturut-turut.
- **KPI streaming:** window 1 dan 15 menit (kecepatan rata-rata, jumlah bus
  bergerak > 1 km/jam dan berhenti ≤ 1 km/jam) di `streaming_window_kpis`.
- **Data kotor dan validasi streaming:** injeksi deterministik (`DIRTY_SEED`,
  `DIRTY_RATE`) untuk `missing_coordinates`, `gps_jump`, `duplicate`,
  `late_out_of_order`; validasi lewat `data_quality.py` dengan disposition
  eksplisit; hitungan injected/detected/handled di `data_quality_counts`.
- **Katalog bersama:** `load_signature_catalog()` dipindah ke `signature.py`
  agar dipakai Spark, backfill, dan ETL.

### Slice baru: backfill, warehouse, ETL, Airflow, dashboard historis

- **Backfill 7 hari** ([backfill.py](../src/bus_pipeline/backfill.py)):
  pesan deterministik (default 7 hari, 1 pesan/menit/bus = 201.600 pesan,
  `DIRTY_RATE=0.01`, `DIRTY_SEED=42`, `TRAFFIC_SEED`) yang memakai
  `DirtyDataInjector` dan katalog MySQL, mengikuti kontrak pesan live. Disimpan
  idempoten ke MongoDB (`_id` stabil per run/tick/indeks, `source="backfill"`,
  `ingest_seq`); ringkasan run dan hitungan injected ada di koleksi
  `backfill_runs`. Model keterlambatan per perjalanan: koridor `MLG-01` relatif
  tepat waktu, `MLG-02` lebih sering terlambat/terlewat (nilai simulasi).
  Dapat dijalankan manual: `python -m bus_pipeline.backfill`.
- **Star schema** ([warehouse.sql](../database/warehouse.sql),
  [warehouse.py](../src/bus_pipeline/warehouse.py)): fakta `fact_stop_event`
  (grain: satu kunjungan terjadwal per bus per halte per waktu jadwal); dimensi
  `dim_route`, `dim_bus`, `dim_stop`, `dim_time` (kunci jam WIB); tabel
  pendukung `etl_batch_runs` dan `batch_data_quality_reports`. Upsert idempoten
  dengan `ON CONFLICT` pada `event_natural_key` (bus|rute|halte|waktu jadwal).
- **ETL Pandas** ([etl.py](../src/bus_pipeline/etl.py)): membaca MongoDB,
  mengurutkan (backfill lebih dulu, lalu live), memvalidasi tiap pesan dengan
  `data_quality.py`, menurunkan fakta kunjungan (`on_time` / `late` / `missed`)
  lewat logika signature, lalu memuat dimensi dan fakta ke PostgreSQL beserta
  hitungan injected/detected/handled batch. Dapat dijalankan manual:
  `python -m bus_pipeline.etl`.
- **Airflow** ([dags/bus_warehouse_etl.py](../dags/bus_warehouse_etl.py),
  [docker/airflow](../docker/airflow)): layanan `airflow` di Compose
  (SequentialExecutor, UI `http://127.0.0.1:8080`, kredensial dari
  `AIRFLOW_ADMIN_USER`/`AIRFLOW_ADMIN_PASSWORD`, default `admin`/`admin`).
  DAG `@daily`, `retries=2`, `retry_delay=2 menit`, `max_active_runs=1`; di-trigger
  otomatis saat startup (`AIRFLOW_AUTO_TRIGGER`). Task `ensure_backfill_data`
  dilewati bila run `7d-backfill` sudah ada (kecuali `FORCE_BACKFILL=true`).
- **API dan dashboard historis:** `/api/positions`, `/api/signature`,
  `/api/stops`, `/api/routes`, `/api/data-quality`, `/api/kpis`, ditambah
  `/api/historical/routes` dan `/api/historical/data-quality`. Dashboard
  menampilkan rute terbaik/terburuk, scheduled/observed/missed stops, on-time
  rate (missed stop masuk penyebut), rata-rata keterlambatan, serta hitungan
  data quality live vs batch.

### Batasan data yang perlu dipertahankan dalam dokumentasi

- Rute dan koordinat halte merupakan waypoint/geometri simulasi berbasis
  OSM/OSRM, bukan trase lengkap atau koordinat resmi operator.
- Peta memakai tile OpenStreetMap dari internet; daftar bus tetap tersedia
  bila tile tidak dapat dimuat.
- Headway, pembagian 10 bus per rute, dan model keterlambatan backfill adalah
  nilai simulasi, bukan jadwal, armada, atau kinerja operator yang sebenarnya.
- Data historis adalah hasil backfill sintetis, bukan rekaman operasional.

## Verifikasi

Perintah dijalankan dari root repo di Dev Container.

| Cakupan | Perintah | Hasil terakhir |
|---|---|---|
| Unit (30 tes) | `python -m unittest tests/test_simulator.py tests/test_signature.py tests/test_dirty_data.py tests/test_kpi_and_missed_stop.py tests/test_backfill.py tests/test_warehouse.py tests/test_etl.py tests/test_airflow_dag.py tests/test_dashboard.py -v` | OK (30 tes) |
| Acceptance Compose (3 tes) | `python -m unittest discover -s tests -p "test_live_pipeline.py" -v` | OK (±5 menit) |

Acceptance Compose memverifikasi: 20 bus tampil dan posisi maju; master data
MySQL; KPI dan data quality live; backfill 201.600 pesan di MongoDB; dimensi
(2 rute, 20 bus, 11 halte) dan fakta terisi; `/api/historical/routes` dan
`/api/historical/data-quality` terisi; DAG Airflow terdaftar; ETL dijalankan
dua kali pada data beku tanpa mengubah jumlah `fact_stop_event`.

Yang **tidak** diverifikasi oleh tes otomatis:

- Kewajaran nilai on-time rate/missed/delay dan kedekatan injected vs detected
  batch (tes hanya memeriksa struktur, `detected == handled`, dan `injected > 0`).
- Retry Airflow secara aktual (hanya konfigurasi `retries` yang diperiksa
  secara statis; satu kegagalan impor sempat terjadi saat pengembangan dan
  diperbaiki, tetapi tidak ada tes retry).
- Tampilan visual dashboard historis di browser.
- Menjalankan ulang seluruh stack dari volume bersih di komputer lain.

## Gap tersisa

| Area | Kondisi sekarang | Yang perlu diselesaikan |
|---|---|---|
| Angka historis | Run Compose manual sebelum perbaikan urutan ETL: on-time rate 8,33% (`MLG-02`) dan 3,23% (`MLG-01`) dari hanya 60/62 kunjungan terjadwal (data backfill nyaris tidak terproses). Dicek ulang secara offline (backfill 7 hari + ETL dengan katalog dari `mysql-init.sql`, 201.600 pesan, 8.377 fakta): `MLG-01` 74,18% (4.179 terjadwal, 946 missed, rata-rata telat 64,8 dtk), `MLG-02` 41,35% (4.198 terjadwal, 2.093 missed, rata-rata telat 180,1 dtk). Angka ini belum dilihat lewat dashboard setelah `compose up` ulang. **Missed stop kemungkinan terlalu tinggi** (lihat baris berikutnya). | Perbaiki model gerak backfill, hitung ulang, lalu verifikasi lewat `/api/historical/routes` sebelum dipakai di laporan. |
| Batch data quality | Hasil offline (setelah perbaikan urutan): injected vs detected `missing_coordinates` 1.986 vs 1.986, `duplicate` 2.004 vs 2.004, `late_out_of_order` 2.018 vs 2.014, tetapi `gps_jump` 1.976 vs **6.819**. Dari 6.819 deteksi itu, 3.172 berada di dalam geofence halte dan 3.843 berkecepatan 0; sekitar 4.843 adalah positif palsu. Penyebab terindikasi: backfill memindahkan bus langsung ke koordinat halte (atau ke terminal) sehingga kecepatan implisit antar-sampel 1 menit > 60 km/jam, lalu ditolak validator; bacaan yang ditolak itu justru bacaan kedatangan, sehingga missed stop membengkak. Ini hipotesis yang konsisten dengan data, belum diuji dengan perbaikan. | Ubah model gerak backfill agar posisi mulus (tanpa lompatan > 60 km/jam) dan kedatangan tetap terdeteksi; tambah tes bahwa backfill tanpa data kotor menghasilkan 0 `gps_jump`. |
| Hitungan live vs batch | `data_quality_counts` (live) dan `batch_data_quality_reports` (batch) terpisah; MongoDB berisi campuran data live dan backfill sehingga ETL ikut memproses pesan live. | Putuskan apakah ETL harus dibatasi ke `source="backfill"`/jendela waktu tertentu agar laporan batch bersih. |
| Jendela waktu | DAG memakai `BACKFILL_END_TIME` default tetap `2026-12-06T00:00Z`; query 7 hari memakai `MAX(scheduled_time)` pada fakta. | Putuskan jendela relatif terhadap waktu run atau tetap, dan dokumentasikan. |
| Memori ETL | ETL memuat seluruh telemetry ke Pandas; pada devcontainer ±6 GB proses sempat terbunuh (exit 137) saat berjalan bersamaan dengan Spark. Spark diberi `--driver-memory 512m`. Tes idempotensi menghentikan `simulator` dan `spark-streaming` lebih dulu. | Proses per chunk/per bus atau batasi ke jendela waktu bila data bertambah. |
| Retry/idempotensi Airflow | DAG punya `retries=2` dan task verifikasi, tetapi belum ada tes yang memaksa kegagalan lalu retry. | Tambah uji retry/pemuatan ulang bila diperlukan untuk rubrik. |
| Dev Container | `pandas` ditambahkan ke `requirements.txt`; image devcontainer lama belum memilikinya. | `pip install -r requirements.txt` atau rebuild devcontainer. |
| Pustaka Airflow | Image Airflow memasang `paho-mqtt` karena `backfill.py` mengimpor `simulator`. | Pertimbangkan memisahkan `DirtyDataInjector` dari modul MQTT agar ketergantungan lebih ramping. |
| Ruang kerja git | Seluruh perubahan (lama dan baru) masih modified/untracked dan belum di-commit. | Tinjau `git status`, commit per anggota agar kontribusi terlihat (syarat rubrik). |
| Pengumpulan akhir | `laporan.md`, `slides.pdf`, video demo (≤ 5 menit), `refleksi/NIM_Nama.md` per anggota belum ada. | Siapkan sesuai [README.md](../README.md) dan [RUBRIK.md](../RUBRIK.md), termasuk ringkasan data quality, tiga temuan berbasis data, referensi ke 2 koridor, dan pengungkapan penggunaan AI. |

Catatan: definisi *backfill* dan *dirty data* di [CONTEXT.md](../CONTEXT.md)
menjelaskan istilah domain; definisi itu bukan bukti bahwa fiturnya benar.

## Urutan pengerjaan yang disarankan berikutnya

1. **Tinjau angka historis dan batch data quality.** Jalankan stack, tunggu DAG
   selesai, periksa `/api/historical/routes` dan `/api/historical/data-quality`,
   lalu perbaiki model backfill/deteksi batch sesuai tabel gap.
2. **Rapikan cakupan ETL** (hanya backfill atau campuran live) dan jendela waktu.
3. **Perkuat tes** bila perlu: nilai wajar on-time rate pada data seed kecil,
   retry Airflow, dan kedekatan injected vs detected.
4. **Commit per anggota** setelah `git status` ditinjau.
5. **Artefak akhir:** `laporan.md` (arsitektur, skema pesan, star schema,
   ringkasan data quality, hasil signature, tiga temuan, pernyataan AI),
   `slides.pdf`, video demo, dan `refleksi/`.
6. **Uji dari Compose bersih** (tanpa `down -v` pada data yang ingin dipertahankan,
   gunakan project terisolasi seperti acceptance test) lalu perbarui dokumen ini.

## Cara melanjutkan dan menjaga data

- Demo manual: dari root repo jalankan `docker compose up --build`.
  - Dashboard: `http://127.0.0.1:5000`
  - Airflow: `http://127.0.0.1:8080` (butuh beberapa menit sampai siap; backfill
    dan ETL pertama ±1–2 menit setelah Airflow aktif)
  - Hentikan dengan `docker compose down`. Jangan gunakan `down -v` kecuali
    memang ingin menghapus volume.
- Acceptance Compose memakai project terisolasi dan membersihkan stack tesnya
  sendiri (`down --volumes` hanya pada project tes), tetapi dashboard tetap
  memakai port host `5000`; hentikan demo manual dahulu. Jangan membatalkan tes
  di tengah jalan karena stack tes tidak ikut dibersihkan (hapus manual dengan
  `docker compose --project-name <nama-project-tes> down --volumes`).
- Seed MySQL dimuat saat volume database dibuat kosong. Volume bernama
  `mysql-routes-v2`; perubahan seed berikutnya tidak otomatis diterapkan pada
  volume yang sudah terisi.
- Skema PostgreSQL signature dan warehouse dibuat idempoten oleh layanan
  streaming, dashboard, dan task Airflow sehingga tersedia pada volume lama.
- Working tree berisi perubahan modified dan untracked yang perlu ditinjau dengan
  `git status` sebelum commit; jangan menjalankan `git reset`/`git clean`.
- Jika melanjutkan di **Dev Container** (`.devcontainer/devcontainer.json`),
  lingkungan memakai **Docker-in-Docker** (`docker-in-docker:2`, `"moby": false`).
  Memori ±6 GB cukup ketat untuk seluruh stack; hindari menjalankan ETL manual
  bersamaan dengan Spark.

## Prompt handoff untuk AI berikutnya

Salin prompt berikut saat melanjutkan pekerjaan di workspace devcontainer:

```text
Kamu melanjutkan proyek PID-C-05, Topik 4 Varian A (Bus Kota) di workspace
devcontainer. Kerjakan langsung di repo yang sedang terbuka; jangan mulai
ulang dari nol.

Sebelum mengubah kode:
1. Baca CONTEXT.md, docs/adr/0001-postgresql-analytics-store.md,
   docs/implementation-status.md, README.md, TOPIK-4.md, dan SPEC.md.
2. Periksa git status dan baca file yang akan diubah. Pertahankan seluruh
   perubahan yang sudah ada di working tree; jangan gunakan git reset,
   git clean, atau menghapus volume database.
3. Scope rute sudah disepakati: gunakan 2 koridor (MLG-01, MLG-02) dengan
   10 bus per koridor (total 20 bus).

Yang telah tersedia dan terverifikasi (30 tes unit OK, 3 acceptance Compose OK):
- Jalur live: simulator 20 bus -> MQTT -> bridge -> Kafka -> Spark ->
  MongoDB raw dan PostgreSQL (posisi, signature, KPI 1/15 menit, DQ live).
- Master data MySQL (2 rute, 11 halte, 26 route_stops, 20 jadwal, geometri OSM).
- Signature Varian A, data kotor 4 jenis (DIRTY_RATE=0.01, DIRTY_SEED=42),
  validasi streaming dengan disposition eksplisit.
- Backfill 7 hari deterministik (backfill.py; 201.600 pesan; koleksi MongoDB
  telemetry + backfill_runs), star schema (database/warehouse.sql, warehouse.py:
  fact_stop_event, dim_route, dim_bus, dim_stop, dim_time, etl_batch_runs,
  batch_data_quality_reports), ETL Pandas (etl.py), DAG Airflow
  pid_c05_bus_warehouse_etl (dags/, layanan airflow di Compose, UI :8080),
  API /api/historical/routes dan /api/historical/data-quality, serta bagian
  historis di dashboard.

Yang BELUM dikerjakan / belum terverifikasi:
1. Kewajaran angka historis: pada run manual sebelum perbaikan urutan ETL,
   on-time rate hanya ~8% dan ~3% dengan missed stop sangat tinggi. Periksa
   ulang dan perbaiki model backfill/penurunan fakta (sampling 1 menit dapat
   melewati geofence 50 m).
2. Konsistensi injected vs detected pada batch data quality (late_out_of_order
   dan gps_jump tidak sebanding sebelum perbaikan urutan).
3. Cakupan ETL (campuran data live+backfill), jendela waktu, dan memori ETL.
4. Tes retry Airflow; commit per anggota.
5. laporan.md, slides.pdf, video-demo, dan refleksi/ per anggota.

Urutan kerja: tulis tes perilaku yang gagal terlebih dahulu; implementasikan
perubahan minimal; jalankan tes unit dan acceptance Compose; lalu perbarui
docs/implementation-status.md.

Saat menjalankan acceptance Compose (test_live_pipeline.py), pastikan tidak ada
demo manual yang memakai port 5000 dan jangan membatalkan tes di tengah jalan.
Untuk demo manual gunakan `docker compose up --build` dan hentikan dengan
`docker compose down` (tanpa -v).

Berikan pembaruan singkat dalam Bahasa Indonesia. Di akhir, laporkan file yang
diubah, tes/perintah dan hasilnya, gap yang tersisa, serta langkah berikutnya.
Jangan mengklaim fitur atau hasil tes yang belum diverifikasi.
```
