# Panduan & Script Rekaman Video Demo (≤ 5 Menit) — PID-C-05

Dokumen ini memandu langkah rekaman `video-demo.mp4` (atau tautan di `video-demo.link`) beserta pembagian narasi per anggota agar seluruh kriteria penilaian pada `RUBRIK.md` dan `TOPIK-4.md` terlihat jelas dalam waktu maksimal **5 menit** (target **4 menit 30 detik**).

## Ringkasan Pembagian Anggota

| Anggota | Waktu | Durasi | Bagian yang Didemokan |
|---|---|---|---|
| **Maulana Rheza Saputra** | `00:00 – 01:25` | ± 1 mnt 25 dtk | Pembukaan, arsitektur, Docker Compose (10 layanan), alur *ingestion & streaming* (Simulator → MQTT → Bridge → Kafka → Spark → MongoDB) |
| **Surya Ananta** | `01:25 – 02:55` | ± 1 mnt 30 dtk | Dashboard real-time (peta 20 bus, 2 koridor, 11 halte + geofence 50 m), KPI window 1 & 15 menit, Tantangan Signature Varian A |
| **Jhons Janner Samuel S** | `02:55 – 04:30` | ± 1 mnt 35 dtk | Airflow DAG (`pid_c05_bus_warehouse_etl`), Star Schema PostgreSQL, Perbandingan Rute 7 Hari, Ringkasan Data Quality (4 jenis data kotor), Penutup |

---

## Persiapan Sebelum Rekaman (5 menit sebelum mulai merekam)

1. Pastikan Docker memiliki alokasi **RAM minimal 6 GB** dan port `5000`, `8080`, `5432`, `1883`, `9092` bebas.
2. Jalankan sistem dari root repository `PID-C-05`:
   ```bash
   ./src/scripts/start.sh
   # atau di Windows PowerShell: .\src\scripts\start.ps1
   # atau langsung: docker compose up --build -d
   ```
   *(Jika volume MongoDB lama masih menyimpan backfill versi awal, jalankan `FORCE_BACKFILL=true docker compose up --build -d` satu kali.)*
3. Tunggu **±4–5 menit** hingga DAG `pid_c05_bus_warehouse_etl` di Airflow berstatus `success` (`docker compose logs --tail 10 airflow`).
4. Siapkan tiga jendela/tab (gunakan alamat `127.0.0.1`, bukan `localhost`):
   - **Terminal** di direktori `PID-C-05`
   - **Tab 1:** Dashboard Armada (`http://127.0.0.1:5000`)
   - **Tab 2:** Airflow UI (`http://127.0.0.1:8080`, sudah login `admin` / `admin`)

> **Tips rekaman:** Cukup satu anggota yang *share screen* (yang Docker-nya aktif), lalu ketiga anggota bergantian berbicara sesuai pembagian waktu agar transisi mulus.

---

## Script Narasi & Aksi Layar (Target: 4 Menit 30 Detik)

### Bagian 1 — Maulana Rheza Saputra (`00:00 – 01:25`)
**Fokus:** Pembukaan, Core Stack, & Alur Ingestion–Streaming

- **`00:00 – 00:25` | Layar:** Slide judul / diagram arsitektur di `laporan.md`.
  > *"Halo semuanya, kami dari kelompok **PID-C-05** mengerjakan **Topik 4 — Fleet Telematics, Varian A: Bus Kota** untuk studi kasus Trans Jatim Malang Raya. Kelompok kami terdiri dari saya **Maulana Rheza Saputra** di bagian ingestion dan streaming, **Surya Ananta** di domain rute, signature, dan dashboard, serta **Jhons Janner Samuel** di storage, warehouse, dan Airflow. Secara arsitektur, sistem kami menggabungkan jalur **streaming real-time** dan **batch warehouse 7 hari** sepenuhnya secara lokal dengan Docker Compose."*

- **`00:25 – 00:55` | Layar:** Terminal — jalankan `docker compose ps`.
  > *"Di sini terlihat seluruh **10 layanan core stack** berjalan aktif dalam satu perintah `docker compose up --build`: **MySQL** untuk master data rute dan jadwal, **Simulator Python**, **Mosquitto MQTT**, **Bridge MQTT ke Kafka**, **Apache Kafka**, **Spark Structured Streaming**, **MongoDB** untuk data mentah, **PostgreSQL** untuk proyeksi live dan data warehouse, **Airflow** untuk orkestrasi ETL, serta **Dashboard Flask**."*

- **`00:55 – 01:25` | Layar:** Terminal — tampilkan 1 dokumen mentah dari MongoDB:
  ```bash
  docker compose exec mongo mongosh -u pid -p change-me --authenticationDatabase admin --quiet --eval "db.getSiblingDB('pid').telemetry.findOne()"
  ```
  > *"Simulator kami menggerakkan **20 bus** pada laju **1 pesan per detik per bus**, sekaligus menyisipkan **4 jenis data kotor** secara terkontrol sekitar 1% per tipe: koordinat hilang, GPS jump, duplikat, dan pesan terlambat. Semua pesan diteruskan lewat MQTT, Bridge, dan Kafka, lalu diproses Spark Structured Streaming dan disimpan mentahnya di MongoDB seperti yang terlihat—lengkap dengan field wajib `device_id`, `device_type`, `vehicle_id`, `timestamp`, dan objek `data` untuk GPS serta penumpang. Selanjutnya, visualisasi real-time akan dijelaskan oleh Surya."*

---

### Bagian 2 — Surya Ananta (`01:25 – 02:55`)
**Fokus:** Dashboard Peta Real-Time, KPI Window, & Tantangan Signature Varian A

- **`01:25 – 02:05` | Layar:** Tab 1 (`http://127.0.0.1:5000`) — tunjukkan peta Leaflet, klik popup salah satu halte (`H`) & garis rute, dan *toggle* kontrol layer.
  > *"Terima kasih Rheza. Sekarang kita lihat **Dashboard Armada** di port `5000`. Di peta ini tampil **20 bus bergerak real-time** di atas **2 koridor Trans Jatim Malang Raya** dari master data MySQL: **Koridor I** biru untuk Hamid Rusdi–Batu dan **Koridor II** oranye untuk Talangagung–Madyopuro. Jalur geometrinya mengikuti rute jalan pulang-pergi OpenStreetMap/OSRM—termasuk ruas satu arah di pusat kota Malang—dan dilengkapi **11 halte representatif** dengan lingkaran **geofence radius 50 meter** serta kontrol layer."*

- **`02:05 – 02:25` | Layar:** Gulir ke bagian **KPI streaming (window 1 & 15 menit)**.
  > *"Di bawah peta, Spark Structured Streaming terus memperbarui **KPI streaming window 1 menit dan 15 menit**, menampilkan kecepatan rata-rata armada, jumlah bus bergerak di atas 1 km/jam, jumlah bus berhenti, serta jumlah sampel yang terproses."*

- **`02:25 – 02:55` | Layar:** Gulir ke bagian **Event halte dan alert rute**.
  > *"Untuk **tantangan signature Varian A**, modul `signature.py` menghitung jarak **Haversine** setiap pembacaan GPS valid terhadap geofence 50 meter untuk mencatat event **arrival** dan **departure** di tiap halte. Waktu tiba dibandingkan dengan jadwal di MySQL: jika terlambat lebih dari **5 menit**, sistem menerbitkan alert `late_arrival`; jika lebih dari **10 menit** tanpa kedatangan, dicatat sebagai `missed_stop`. Selain itu, jika bus menyimpang lebih dari **200 meter** dari koridor selama **2 pembacaan GPS valid berturut-turut**, alert `route_deviation` aktif hingga bus kembali ke koridor. Selanjutnya untuk proses batch warehouse dan kualitas data akan dijelaskan oleh Jhons."*

---

### Bagian 3 — Jhons Janner Samuel S (`02:55 – 04:30`)
**Fokus:** Airflow DAG, Star Schema, Perbandingan Rute 7 Hari, Data Quality, & Penutup

- **`02:55 – 03:25` | Layar:** Tab 2 (`http://127.0.0.1:8080`) — buka DAG `pid_c05_bus_warehouse_etl`, tampilkan tab **Graph** (4 task hijau).
  > *"Terima kasih Surya. Masuk ke jalur **batch analytics**, di **Airflow UI** terdapat DAG **`pid_c05_bus_warehouse_etl`** dengan jadwal harian dan `retries=2`. Begitu stack menyala, DAG ini otomatis menjalankan 4 tahap berurutan: `ensure_warehouse_schema`, `ensure_backfill_data` untuk menghasilkan **7 hari data historis sebanyak 201.600 pesan**, `run_pandas_etl` untuk pembersihan data quality dan pemuatan warehouse secara partisi per bus, serta `verify_warehouse_idempotency` untuk memastikan pemuatan ulang tidak menggandakan fakta."*

- **`03:25 – 03:45` | Layar:** Terminal — jalankan query verifikasi Star Schema PostgreSQL:
  ```bash
  docker compose exec postgres psql -U pid -d pid -c "SELECT (SELECT count(*) FROM dim_route) AS dim_route, (SELECT count(*) FROM dim_bus) AS dim_bus, (SELECT count(*) FROM dim_stop) AS dim_stop, (SELECT count(*) FROM dim_time) AS dim_time, (SELECT count(*) FROM fact_stop_event) AS fact_stop_event;"
  ```
  > *"Di PostgreSQL, **star schema** kami terdiri dari **1 tabel fakta** `fact_stop_event` dan **4 tabel dimensi**—`dim_route`, `dim_bus`, `dim_stop`, dan `dim_time`—yang sudah terisi penuh hasil ETL Pandas."*

- **`03:45 – 04:15` | Layar:** Kembali ke Tab 1 (`http://127.0.0.1:5000`), gulir ke **Perbandingan Performa Rute (7 Hari)** lalu **Ringkasan Data Quality (Streaming & Batch ETL)**.
  > *"Hasil warehouse 7 hari langsung ditampilkan di dashboard. Pada **Perbandingan Performa Rute**, terlihat jelas rute terbaik adalah **Koridor I (`MLG-01`)** dengan ketepatan waktu sekitar **93%** dan rata-rata keterlambatan **110 detik**, sedangkan rute terburuk adalah **Koridor II (`MLG-02`)** dengan ketepatan waktu sekitar **59%** dan rata-rata keterlambatan **264 detik** karena jarak siklus yang lebih panjang dan ruang pemulihan jadwal yang lebih sempit."* *(Bacakan persis sesuai angka di layar.)*
  >
  > *"Terakhir, pada **Ringkasan Data Quality**, ke-4 jenis data kotor—`missing_coordinates`, `gps_jump`, `duplicate`, dan `late_out_of_order`—terdeteksi dan ditangani dengan *disposition* masing-masing, dengan tingkat tangkapan **100%** untuk koordinat hilang, GPS jump, dan duplikat, serta **99,85%** untuk pesan terlambat—total **99,96%** data kotor berhasil diisolasi tanpa merusak metrik warehouse."*

- **`04:15 – 04:30` | Layar:** Dashboard utama.
  > *"Demikian demo sistem end-to-end kelompok **PID-C-05** yang mencakup seluruh core stack, tantangan signature Varian A, analisis warehouse 7 hari, dan pengujian otomatis. Terima kasih atas perhatiannya."*
