# Catatan Pengerjaan ? JHONS JANNER SAMUEL S

Catatan ini merangkum perubahan yang dikerjakan untuk tanggung jawab storage,
ETL, kualitas data, Airflow, dan warehouse. Pembaruan dilakukan per tahap agar
anggota tim dapat meninjau kemajuan dan hasil verifikasi.

Pekerjaan pada repositori ini dibuat dengan bantuan Copilot; pemilik catatan
bertanggung jawab meninjau kode dan memahami implementasinya.

## 2026-12-03

### Data master MySQL

- Menambahkan skema terminal, rute, bus, jadwal, dan konfigurasi jadwal pada
  `src/storage/mysql/schema.sql`.
- Menambahkan loader yang memvalidasi konfigurasi JSON dan melakukan upsert
  transaksional pada `src/storage/mysql/load_master_data.py`.
- Menambahkan panduan penggunaan di `src/storage/mysql/README.md` dan dependensi
  MySQL Connector.
- Validasi konfigurasi berhasil: 4 rute, 5 terminal, 20 bus, dan 20 jadwal;
  pemeriksaan sintaks Python juga berhasil.
- Belum menguji koneksi atau memuat data ke server MySQL lokal karena akses
  ditolak tanpa kredensial lokal yang sesuai.
- Menambahkan `read_master_data(connection)` untuk mengambil terminal, rute,
  dan bus dari MySQL dalam bentuk yang diterima loader warehouse, dengan
  pengujian unit menggunakan koneksi tiruan.
- Menambahkan `src/storage/etl/pipeline.py` untuk mengambil telemetri MongoDB
  berdasarkan jendela event-time, menjalankan transform Pandas, lalu
  meneruskan hasil dan metadata eksplisit ke loader PostgreSQL.
- Menambahkan indeks MongoDB untuk query batch berdasarkan event-time dan
  urutan deterministik; run ID dan injected-count manifest tetap wajib
  disediakan pemanggil, bukan ditebak oleh pipeline.
- Cakupan saat ini terminal saja; konfigurasi proyek belum menyediakan halte
  antara dan jadwal kedatangannya.

### Penyimpanan telemetri mentah MongoDB

- Menambahkan `src/storage/mongodb/raw_telemetry.py` untuk menyimpan payload utuh
  beserta metadata waktu terima dan waktu kejadian.
- Penyimpanan mempertahankan pesan duplikat agar dapat dihitung pada tahap
  kualitas data; indeks `message_id` dibuat non-unik.
- Menambahkan indeks untuk pencarian berdasarkan ID pesan dan bus/waktu,
  dependensi PyMongo, panduan penggunaan, dan contoh konfigurasi MongoDB.
- Menambahkan pengujian unit untuk payload, timestamp, duplikat, validasi
  field wajib, dan indeks.
- Empat pengujian unit berhasil dijalankan tanpa koneksi MongoDB.
- Belum diintegrasikan dengan consumer MQTT/Kafka atau diuji terhadap
  database MongoDB lokal.

### ETL Pandas dan pemeriksaan kualitas data

- Menambahkan `src/storage/etl/telemetry.py` untuk menormalisasi dokumen MongoDB
  ke DataFrame Pandas dan menghasilkan hitungan injected, detected, serta
  handled per tipe data kotor.
- Menangani koordinat hilang/tidak valid termasuk `0,0`, GPS jump di atas
  60 km/jam, duplikasi `message_id`, dan pesan out-of-order/terlambat.
- Pesan duplikat, koordinat bermasalah, GPS jump, dan pesan lewat batas
  keterlambatan tetap tersedia untuk audit historis; kelayakan real-time dan
  kandidat posisi terkini ditandai terpisah.
- Hitungan injected wajib diberikan eksplisit dari simulator; ETL tidak
  mengasumsikan nilai nol bila manifest belum tersedia.
- Lima pengujian ETL lulus, termasuk toleransi pesan out-of-order sampai
  120 detik serta penanganan koordinat `0,0`. Pengujian MySQL JSON dan empat
  pengujian MongoDB juga lulus.
- Belum terhubung ke MongoDB, PostgreSQL, atau Airflow karena layanan dan
  kontrak simulator final belum tersedia.

### Rancangan warehouse PostgreSQL

- Menambahkan `src/storage/postgresql/schema.sql` dengan lima dimensi dan empat
  fakta: telemetri, kunjungan terminal, alert, dan ringkasan kualitas data.
- Menambahkan query tujuh hari yang menghitung on-time rate dengan seluruh
  kunjungan terjadwal?termasuk yang missed?sebagai denominator, serta
  menampilkan jumlah kedatangan, missed stop, dan rata-rata keterlambatan.
- Menambahkan panduan skema dan grain tabel di
  `src/storage/postgresql/README.md`.
- Skema dan query belum dijalankan pada PostgreSQL; data kunjungan terminal
  terjadwal dan alert belum tersedia dari komponen streaming.
- Menambahkan `src/storage/postgresql/loader.py` untuk upsert dimensi, fakta
  telemetri unik, kunjungan terminal, alert, dan ringkasan kualitas data
  secara transaksional dan idempotent.
- Loader memvalidasi referensi bus/rute/terminal, membedakan kunjungan
  teramati dan missed, menghitung keterlambatan serta status on-time, dan
  membatasi jenis alert pada kontrak warehouse.
- Menambahkan dokumentasi bentuk input normalized `stop_visits` dan `alerts`
  beserta batasan validasinya di `src/storage/postgresql/README.md`.
- Lima pengujian loader lulus dengan koneksi uji, mencakup telemetry, kualitas,
  kunjungan teramati/missed, alert, dan penolakan terminal di luar rute.
- Verifikasi ulang: 5 pengujian ETL, 4 pengujian MongoDB, 5 pengujian
  PostgreSQL, serta validasi master data (4 rute, 5 terminal, 20 bus,
  20 jadwal) berhasil. Pengujian unit menggunakan koneksi tiruan, bukan
  integrasi database.
- Verifikasi terbaru setelah penambahan reader MySQL dan pipeline batch:
  1 pengujian MySQL, 8 pengujian ETL, 4 pengujian MongoDB, dan 5 pengujian
  PostgreSQL lulus; validasi master data juga berhasil.
- Menambahkan `docker-compose.yml` untuk MySQL, MongoDB, dan PostgreSQL,
  termasuk volume persisten, health check, serta penerapan awal skema MySQL
  dan PostgreSQL. Compose ini hanya mencakup database layer; integrasi MQTT,
  Kafka, Spark, Airflow, dan dashboard masih perlu digabungkan bersama
  pemilik komponennya.
- Belum diuji pada server PostgreSQL karena `psql`, driver Psycopg, dan layanan
  PostgreSQL tidak tersedia di lingkungan ini.

## 2026-12-04

### Docker Compose dan Airflow

- Memperluas Compose untuk membangun image Airflow, menjalankan scheduler dan
  webserver, menginisialisasi metadata database terpisah, serta memuat master
  data MySQL setelah database sehat.
- Menambahkan DAG `telemetry_batch_to_warehouse` dengan interval harian. DAG
  membaca manifest per jendela dari koleksi MongoDB `data_quality_manifests`;
  `run_id`, rentang waktu, dan empat injected counts wajib tersedia.
- DAG dibuat paused secara default agar tidak menjalankan ETL sebelum pemilik
  simulator menyepakati dan mengirim kontrak manifest. Event kunjungan
  terminal dan alert dari streaming masih belum terhubung.
- Membuka konfigurasi JSON `src/data/routes/` agar dapat disertakan dalam repo dan
  image; file tersebut dibutuhkan untuk seed master data pada clean startup.
- Verifikasi dalam container berhasil: Compose config dan image build,
  pemuatan DAG tanpa import error, 4 tes manifest Airflow, 8 tes ETL, validasi
  master data (4 rute, 5 terminal, 20 bus, 20 jadwal), seed MySQL, serta
  health endpoint Airflow.
- Verifikasi mandiri terbaru: seluruh 22 tes storage/Airflow lulus (4 MongoDB,
  1 MySQL, 8 ETL, 5 PostgreSQL, dan 4 Airflow); loader berhasil memuat
  master data, seluruh layanan Compose aktif, dan DAG terdaftar tanpa import
  error. DAG tetap paused dan belum dapat menjalankan batch tanpa manifest
  simulator.
- Belum menjalankan acceptance test ETL lintas database karena manifest
  simulator dan feed stop-event/alert belum tersedia. Komponen MQTT, Kafka,
  Spark, dan dashboard juga tetap berada di luar Compose bagian storage ini.

## Tahap berikutnya

- Validasi koleksi terhadap kontrak pesan final bersama pemilik simulator.
- Jalankan pengujian integrasi terhadap database MongoDB lokal.
- Menunggu format run ID dan manifest injected counts dari Maulana; kontrak
  Airflow tidak ditetapkan sepihak.
- Hubungkan input normalized stop-event/alert dengan producer streaming dan
  implementasikan DAG Airflow setelah tersedia kontrak run ID, manifest,
  layanan PostgreSQL, dan input backfill.
