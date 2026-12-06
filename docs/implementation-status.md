# Status Implementasi dan Alur Lanjutan

Pembaruan: 6 Desember 2026  
Proyek: PID-C-05, Topik 4 Varian A — Bus Kota

## Ringkasan

Demo real-time inti sudah berjalan dari simulator sampai dashboard. Rute dan
halte sudah berasal dari master data MySQL, signature halte/rute sudah
disimpan di PostgreSQL, dan peta menampilkan bus, halte, geofence, serta garis
koridor dengan warna berbeda.

Proyek **belum memenuhi keseluruhan kriteria final**. Bagian terbesar yang
masih perlu dikerjakan adalah data kotor dan pelaporannya, backfill tujuh hari,
ETL/data quality, Airflow, star schema, KPI streaming, dan dashboard historis.

Dengan patokan seluruh kriteria kelengkapan proyek (bukan hanya kesiapan demo),
estimasi progres implementasi saat ini sekitar **40%** dengan kisaran **35–45%**.
Ini perkiraan checklist teknis, bukan nilai akhir; progres milestone dan
kontribusi individu tidak dapat dinilai hanya dari kondisi repo.

## Alur sistem saat ini

```text
Simulator (20 bus)
    -> MQTT -> bridge -> Kafka -> Spark Structured Streaming
                                  |-> MongoDB: raw telemetry
                                  |-> PostgreSQL: posisi terkini dan signature
MySQL: rute, geometri, halte, urutan halte, jadwal
    -> simulator, Spark, dan dashboard
Flask + Leaflet: posisi, event/alert, halte, dan jalur rute
```

## Yang sudah dikerjakan

- **Master data:** dua rute (`MLG-01`, `MLG-02`), 11 halte unik, 26 kunjungan
  halte berurutan, dan jadwal untuk 20 bus tersedia di
  [mysql-init.sql](../database/mysql-init.sql). Geometri pulang-pergi dibentuk
  dari waypoint OSM/OSRM.
- **Simulator dan ingestion live:** 20 bus mengirim pesan JSON setiap detik ke
  MQTT; bridge meneruskan pesan ke Kafka. Spark membaca Kafka, menyimpan raw
  telemetry ke MongoDB, dan memperbarui posisi terkini di PostgreSQL.
- **Signature Varian A:** event tiba/berangkat pada geofence 50 m, alert
  keterlambatan lebih dari lima menit, missed-stop setelah 10 menit tanpa
  kedatangan, dan alert deviasi rute lebih dari 200 m setelah dua pembacaan GPS
  valid berturut-turut. State, event, dan alert disimpan di PostgreSQL.
- **KPI streaming:** agregat window 1 dan 15 menit (kecepatan rata-rata serta
  jumlah bus bergerak > 1 km/jam dan berhenti ≤ 1 km/jam) dihitung oleh
  `kpi.py`, disimpan di `streaming_window_kpis`, dan ditampilkan di dashboard.
- **Dashboard:** peta menampilkan posisi bus, marker halte beserta popup rute,
  lingkaran geofence 50 m, serta geometri koridor berwarna (Koridor I biru,
  Koridor II oranye). Layer dapat diaktifkan/dinonaktifkan; popup jalur
  menunjukkan identitas rute.
- **Data kotor dan validasi streaming:** simulator mendukung injeksi data kotor
  terkontrol dan reproducible (`DIRTY_SEED`, `DIRTY_RATE`, default live `0.01`
  per tipe) untuk empat jenis (`missing_coordinates`, `gps_jump`,
  `duplicate`, `late_out_of_order`) dan mencatat `injected_count` ke
  PostgreSQL. Streaming memvalidasi setiap pesan lewat `data_quality.py`,
  menerapkan disposition eksplisit, mencegah pembacaan tidak valid/terlambat
  memperbarui `current_positions` atau `signature_state`, serta mencatat
  `detected_count` dan `handled_count` di tabel `data_quality_counts`.
- **API:** `/api/positions`, `/api/signature`, `/api/stops`, `/api/routes`,
  `/api/data-quality`, dan `/api/kpis`.
- **Compose:** stack demo lokal mencakup MQTT, Kafka, MongoDB, MySQL, PostgreSQL,
  bridge, simulator, Spark, dan dashboard Flask.
- **Tes yang sudah lulus:** 3 tes KPI & missed-stop (`test_kpi_and_missed_stop.py`),
  6 tes data kotor (`test_dirty_data.py`), 5 tes signature, 4 tes simulator, dan
  2 acceptance test Compose (`test_live_pipeline.py`); pemeriksaan sintaks dan
  konfigurasi Compose juga lulus. Perintah tes tersedia di [README.md](../README.md).

### Batasan data yang perlu dipertahankan dalam dokumentasi

- Rute dan koordinat halte merupakan waypoint/geometri simulasi berbasis
  OSM/OSRM, bukan trase lengkap atau koordinat resmi operator.
- Peta memakai tile OpenStreetMap dari internet; daftar bus tetap tersedia
  bila tile tidak dapat dimuat.
- Headway dan pembagian 10 bus per rute adalah nilai simulasi, bukan jadwal
  maupun jumlah armada resmi.

## Yang masih kurang terhadap target proyek

| Area | Kondisi sekarang | Yang perlu diselesaikan |
|---|---|---|
| Konsistensi spesifikasi | Disepakati memakai **2 koridor** (`MLG-01`, `MLG-02`) dengan 10 bus per koridor (total 20 bus) karena [TOPIK-4.md](../TOPIK-4.md) hanya mensyaratkan "beberapa rute tetap" dan minimal 20 kendaraan. [SPEC.md](../SPEC.md) sudah diselaraskan. | Pastikan laporan dan slide ikut merujuk 2 koridor ini. |
| Data kotor | Simulator live menginjeksikan empat jenis data kotor secara deterministik (`DIRTY_RATE=0.01`, `DIRTY_SEED=42`) dan mencatat `injected_count`. | Tambahkan tampilan ringkasan data quality di UI dashboard/laporan akhir jika diperlukan; pertahankan konsistensi dengan backfill 7 hari. |
| Validasi streaming | Streaming memvalidasi koordinat hilang/nol/out-of-range, GPS jump (>60 km/jam), duplikat (`seen_telemetry_messages`), dan pesan terlambat (>2 menit), serta mencatat `detected_count` dan `handled_count` di `data_quality_counts`. | Selesai untuk jalur streaming; perlu diselaraskan dengan ETL Pandas batch saat backfill & ETL dibangun. |
| Signature dan KPI live | Arrival/departure, late arrival, route deviation, missed-stop (> 10 menit), serta agregat KPI window 1 dan 15 menit sudah berjalan dan tampil di dashboard. | Perhitungan on-time rate (memasukkan missed-stop) pada analisis rute 7 hari di warehouse/dashboard historis. |
| Backfill | Belum ada generator historis tujuh hari. Simulator saat ini menyediakan mode live dan smoke/sekali jalan. | Buat backfill tujuh hari yang deterministik dan dapat dijalankan ulang, termasuk data kotor yang ingin diuji. |
| Warehouse | PostgreSQL menyimpan posisi terkini dan tabel operasional signature; belum ada star schema untuk analisis historis. | Rancang fakta dan dimensi minimal. Contoh awal: `fact_stop_event`, `dim_bus`, `dim_route`, `dim_stop`, dan `dim_time`. |
| ETL dan orkestrasi | Belum ada ETL Pandas/data-quality batch atau DAG Airflow. | Muat data raw/backfill ke warehouse secara idempoten; buat laporan kualitas; jadwalkan dan jalankan pipeline tersebut lewat Airflow. |
| Analisis/dashboard historis | Dashboard saat ini berfokus pada posisi dan event/alert terbaru. | Tambahkan perbandingan kinerja rute tujuh hari, termasuk scheduled/observed/missed stops, on-time rate, dan rata-rata keterlambatan; tampilkan KPI live window. |
| Pengumpulan akhir | Belum terlihat berkas laporan, slide, video demo, dan refleksi anggota di root repo. | Siapkan artefak sesuai [README.md](../README.md) dan [RUBRIK.md](../RUBRIK.md), termasuk ringkasan data quality dan pengungkapan penggunaan AI. |

Catatan: definisi *backfill* dan *dirty data* di [CONTEXT.md](../CONTEXT.md)
menjelaskan istilah domain; definisi itu bukan bukti bahwa fiturnya sudah
diimplementasikan.

## Urutan pengerjaan yang disarankan

1. **Selaraskan cakupan.** Putuskan konflik dua vs empat koridor antara SPEC
   dan implementasi. Untuk melanjutkan tanpa memperluas scope, gunakan dua
   koridor yang sudah ada sampai tim/dosen menyetujui perubahan.
2. **Lengkapi perilaku streaming.** Tambahkan missed-stop dan KPI window
   1/15 menit; tetapkan tes penerimaan untuk kondisi valid, terlambat,
   duplikat, dan GPS jump.
3. **Bangun injeksi dan pengukuran data kotor.** Gunakan seed/rate yang dapat
   dikonfigurasi. Simpan hitungan injected, detected, dan handled per tipe agar
   dapat diverifikasi, bukan hanya dicatat di log.
4. **Tambahkan backfill tujuh hari.** Pastikan pesan mempunyai ID stabil,
   dapat diulang, dan mengikuti kontrak pesan live. Validasi volume dan jumlah
   data kotor yang dihasilkan.
5. **Buat star schema PostgreSQL.** Tetapkan grain fakta, dimensi, kunci, dan
   strategi upsert sebelum memuat data.
6. **Implementasikan ETL Pandas dan data quality.** Baca raw/backfill, validasi
   serta tangani anomali, tulis fakta/dimensi secara idempoten, dan hasilkan
   laporan hitungan.
7. **Orkestrasi dengan Airflow.** Tambahkan DAG setelah ETL bisa dijalankan
   sendiri; uji dependency, retry, dan pemuatan ulang tanpa duplikasi.
8. **Lengkapi dashboard analitik.** Tampilkan KPI live dan hasil perbandingan
   rute tujuh hari dari warehouse.
9. **Jalankan acceptance end-to-end dan siapkan penyerahan.** Uji dari Compose
   bersih, periksa angka sumber-ke-dashboard, perbarui dokumentasi, lalu
   lengkapi laporan, slide, video, dan refleksi.

## Cara melanjutkan dan menjaga data

- Untuk melihat demo saat ini, dari root repo jalankan `docker compose up
  --build`, buka `http://127.0.0.1:5000`, lalu hentikan dengan `docker compose
  down`. Jangan gunakan `down -v` kecuali memang ingin menghapus volume.
- Acceptance Compose memakai project terisolasi dan membersihkan stack tesnya
  sendiri, tetapi dashboard tetap memakai port host `5000`; hentikan demo
  manual dahulu agar tidak terjadi konflik. Tes yang sudah tersedia:

  ```powershell
  python -m unittest discover -s tests -p "test_signature.py" -v
  python -m unittest discover -s tests -p "test_simulator.py" -v
  python -m unittest discover -s tests -p "test_live_pipeline.py" -v
  ```

- Seed MySQL dimuat saat volume database dibuat kosong. Volume sekarang bernama
  `mysql-routes-v2`; perubahan seed berikutnya tidak otomatis diterapkan pada
  volume yang sudah terisi.
- Working tree saat dokumen ini dibuat berisi banyak perubahan modified dan
  untracked. Tinjau `git status` sebelum commit; jangan menjalankan reset/clean
  untuk menghapus perubahan yang belum ditinjau.

## Prompt handoff untuk AI berikutnya

Salin prompt berikut saat melanjutkan pekerjaan di repo:

```text
Kamu melanjutkan proyek PID-C-05, Topik 4 Varian A (Bus Kota). Kerjakan langsung
di repo yang sedang terbuka; jangan mulai ulang dari nol.

Sebelum mengubah kode:
1. Baca CONTEXT.md, docs/adr/0001-postgresql-analytics-store.md,
   docs/implementation-status.md, README.md, TOPIK-4.md, dan SPEC.md.
2. Periksa git status dan baca file yang akan diubah. Working tree berisi
   perubahan modified/untracked yang belum tentu milikmu; pertahankan semuanya.
   Jangan gunakan git reset, git clean, atau hapus volume database.
3. Ada konflik scope: SPEC.md menyebut empat koridor/lima bus per koridor,
   sementara README dan master data MySQL memakai dua koridor/sepuluh bus per
   koridor. Jangan mengubah jumlah rute diam-diam. Jadikan dua rute saat ini
   asumsi kerja sementara dan catat bahwa tim/dosen perlu mengonfirmasi scope.

Yang telah tersedia:
- Compose lokal: simulator 20 bus -> MQTT -> bridge -> Kafka -> Spark
  Structured Streaming -> MongoDB raw dan PostgreSQL live/signature.
- Master data MySQL untuk dua rute, halte, jadwal, dan geometri jalan simulasi.
- Signature arrival/departure geofence 50 m, late arrival >5 menit, dan route
  deviation >200 m setelah dua pembacaan GPS valid.
- Dashboard Leaflet untuk bus, halte, geofence, garis rute biru/oranye, event,
  dan alert; API positions, signature, stops, routes.
- Tes yang ada: test_signature.py, test_simulator.py, test_live_pipeline.py.
- Geometri/halte adalah pendekatan OSM/OSRM, bukan trase atau koordinat resmi.
  Jangan menyebutnya sebagai data resmi.

Target lengkap yang masih perlu dikerjakan:
- Injeksi data kotor yang dapat diulang (minimal tiga jenis; target SPEC:
  missing coordinates, GPS jump, duplicate, late/out-of-order), validasi,
  disposition, dan hitungan injected/detected/handled per jenis.
- Missed-stop setelah 10 menit tanpa kedatangan; KPI streaming window 1 dan
  15 menit; backfill historis tujuh hari yang reproducible.
- Star schema PostgreSQL, ETL Pandas dan laporan data quality, DAG Airflow,
  analisis performa rute tujuh hari, dan dashboard historis.
- Acceptance tests untuk perilaku baru, lalu laporan, slide, video demo, dan
  refleksi anggota.

Estimasi kelengkapan teknis saat handoff sekitar 40% (kisaran 35-45%), bukan
nilai resmi. Gunakan docs/implementation-status.md sebagai daftar status
terkini dan perbarui jika menemukan perubahan yang lebih baru.

Urutan kerja: konfirmasi scope; pilih satu vertical slice prioritas dari gap
di atas; tulis tes perilaku yang gagal; implementasikan perubahan minimal;
jalankan tes target dan acceptance yang relevan; lalu perbarui dokumentasi.
Prioritas berikut yang disarankan adalah dirty-data injection beserta
pengukuran injected/detected/handled, karena ini wajib untuk penilaian dan
menjadi dasar backfill serta ETL. Jangan mengerjakan semua gap sekaligus.

Saat menjalankan acceptance Compose, pastikan port host 5000 tidak sedang
dipakai. Tes acceptance memakai project terisolasi, tetapi port dashboard tetap
5000. Untuk menjalankan demo manual gunakan docker compose up --build dan
hentikan dengan docker compose down (tanpa -v). Jangan menghapus volume.

Berikan pembaruan singkat dalam Bahasa Indonesia. Di akhir, laporkan file yang
diubah, tes/perintah dan hasilnya, gap yang tersisa, serta langkah berikutnya.
Jangan mengklaim fitur atau hasil tes yang belum diverifikasi.
```
