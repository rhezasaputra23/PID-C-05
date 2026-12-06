# Refleksi Individu — Proyek Akhir PID-C-05

- **Nama:** Maulana Rheza Saputra
- **NIM:** `[ISI_NIM_ANDA]` *(ubah juga nama berkas menjadi `<NIM>_Maulana_Rheza_Saputra.md` sebelum pengumpulan)*
- **Kelompok / Topik:** PID-C-05 — Topik 4 (*Fleet Telematics*), Varian A (Bus Kota)
- **Peran Utama:** *Ingestion & Streaming*

---

## 1. Kontribusi Teknis Utama

Pada proyek PID-C-05 ini saya bertanggung jawab pada alur pembangkitan data telematika dan pemrosesan *real-time streaming*:

1. **Simulator Armada 20 Bus & Injeksi Data Kotor (`src/bus_pipeline/simulator.py`):**
   - Membangun simulator deterministik untuk 20 unit bus (`BUS-001` s.d. `BUS-020`, 10 bus pada Koridor `MLG-01` dan 10 bus pada Koridor `MLG-02`) yang membaca geometri jalan pulang-pergi dan jadwal keberangkatan langsung dari MySQL, lalu mempublikasikan pesan JSON tiap detik ke topik MQTT `buses/<bus_id>/telemetry`.
   - Mengimplementasikan `DirtyDataInjector` berbasis *seed* (`DIRTY_SEED=42`, `DIRTY_RATE=0.01`) untuk menyisipkan 4 jenis anomali terkontrol (`missing_coordinates`, `gps_jump`, `duplicate`, dan `late_out_of_order`) serta mencatat `injected_count` ke PostgreSQL.
2. **Ingestion MQTT ke Kafka (`mosquitto/`, `src/bus_pipeline/bridge.py`, `docker-compose.yml`):**
   - Mengonfigurasi broker Eclipse Mosquitto dan layanan *bridge* Python (`paho-mqtt` ke `kafka-python`) dengan *partition key* `vehicle_id` menuju topik `bus-telemetry` pada Apache Kafka KRaft.
3. **Spark Structured Streaming (`src/bus_pipeline/streaming.py`, `docker/spark/Dockerfile`):**
   - Membaca aliran pesan Kafka secara *micro-batch* (`foreachBatch` setiap 2 detik), menyimpan seluruh pesan mentah ke koleksi MongoDB `telemetry` dengan indeks `message_id`, menjalankan deduplikasi (`seen_telemetry_messages`) serta validasi kualitas data sebelum memperbarui `current_positions`, state *signature*, dan sampel KPI di PostgreSQL.
   - Menyiapkan lingkungan Dev Container Docker-in-Docker (`.devcontainer/devcontainer.json`) dan pengujian `tests/test_simulator.py` serta `tests/test_live_pipeline.py`.

---

## 2. Kendala Teknis & Solusi

1. **Pesan Terlambat & Loncatan GPS Menggeser Posisi Bus Mundur di Peta Live:**
   - *Kendala:* Ketika simulator menyisipkan pesan `late_out_of_order` (-180 detik) atau `gps_jump` (+0,05° lintang), pembaruan langsung ke `current_positions` membuat marker bus melompat keluar rute atau mundur ke posisi masa lalu.
   - *Solusi:* Mengurutkan batch per `(vehicle_id, timestamp)` dan memvalidasi tiap pesan terhadap `BusQualityState` sebelum menyentuh tabel operasional, ditambah klausa `WHERE current_positions.event_time <= EXCLUDED.event_time` pada *upsert* PostgreSQL, sedangkan pesan mentah tetap utuh di MongoDB.
2. **Penurunan Performa Upsert MongoDB Saat Koleksi Mencapai Ratusan Ribu Dokumen:**
   - *Kendala:* Setelah koleksi `telemetry` di MongoDB terisi 201.600 dokumen *backfill*, operasi `ReplaceOne({"message_id": ...})` dari Spark melakukan *full collection scan* (`COLLSCAN`) yang memperlambat tiap *micro-batch*.
   - *Solusi:* Menambahkan pembuatan indeks eksplisit `create_index("message_id")` saat inisialisasi layanan streaming dan backfill sehingga *upsert* turun dari ~138 ms per dokumen menjadi di bawah 1 ms.

---

## 3. Pembelajaran Utama

- Memahami perbedaan tanggung jawab antara penyimpanan *raw* (*append/retain everything* di MongoDB untuk kebutuhan audit dan pemrosesan ulang historis) dengan penyimpanan proyeksi operasional *live* di PostgreSQL yang harus ketat menolak data terlambat maupun tidak valid.
- Mempelajari cara mengintegrasikan broker IoT ringan (MQTT) dengan *message log* terdistribusi (Kafka) dan Spark Structured Streaming dalam jaringan kontainer lokal dengan *healthcheck* terurut sehingga seluruh pipeline dapat menyala otomatis tanpa intervensi manual.
