# Laporan Proyek PID-C-05 — Fleet Telematics Bus Kota

> **DRAF.** Lengkapi bagian bertanda `TODO` dengan hasil pengujian dan angka
> aktual sebelum laporan dikumpulkan. Jangan mengisi hasil pipeline dengan
> angka perkiraan.

## Identitas

- Mata kuliah: Pengolahan dan Integrasi Data
- Kelompok: PID-C-05
- Topik: Topik 4 Varian A — Fleet Telematics Bus Kota
- Anggota dan NIM: TODO

## 1. Ringkasan

Proyek ini membangun pipeline telemetri untuk armada simulasi 20 bus pada
empat rute di Malang. Simulator mengirim posisi dan telemetri penumpang melalui
MQTT. Bridge meneruskan pesan ke Kafka, Spark memproses stream, MongoDB
menyimpan pesan mentah, MySQL menyimpan data master rute, Airflow menjalankan
ETL Pandas dan pemeriksaan kualitas data, lalu PostgreSQL menyimpan warehouse
dan proyeksi streaming yang dibaca dashboard Flask.

Seluruh layanan dirancang berjalan lokal menggunakan Docker Compose. Status
reproduksibilitas: **TODO — catat tanggal, perintah, dan hasil uji clean start**.

## 2. Arsitektur

```text
Simulator Python → MQTT/Mosquitto → Bridge → Kafka → Spark Structured Streaming
                                                ├→ MongoDB (telemetri mentah)
                                                └→ PostgreSQL (posisi, KPI, alert)
MySQL (master rute/jadwal) → Airflow + Pandas ETL → PostgreSQL (star schema)
PostgreSQL → Dashboard Flask (posisi, KPI, alert, riwayat, performa rute)
```

Diagram dan penjelasan desain: [src/docs/system-architecture.md](src/docs/system-architecture.md)
dan [src/docs/architecture-diagram.md](src/docs/architecture-diagram.md).

## 3. Skema pesan

Simulator saat ini mengirim envelope JSON dengan `message_id`, `run_id`,
`bus_id`, `device_id`, `route_id`, `trip_id`, `timestamp`, `data`, dan
`quality_flags`. Objek `data` berisi koordinat, kecepatan, heading, jumlah
penumpang naik/turun, dan okupansi. Rincian implementasi dapat dilihat di
`src/bus_pipeline/simulator.py`.

| Kelompok field | Field | Keterangan |
|---|---|---|
| Identitas | `message_id`, `run_id`, `bus_id`, `device_id`, `route_id`, `trip_id` | ID pesan/run, bus, perangkat, rute, dan perjalanan |
| Waktu | `timestamp` | Waktu kejadian dalam ISO 8601 |
| Posisi | `data.lat`, `data.lon`, `data.speed_kmh`, `data.heading` | Posisi dan gerak bus |
| Penumpang | `data.passengers_in`, `data.passengers_out`, `data.occupancy` | Perubahan dan jumlah penumpang |
| Kualitas | `quality_flags` | Jenis anomali yang sengaja diinjeksi |

**Pemeriksaan spesifikasi:** Topik 4 juga mensyaratkan `device_type` dan
`vehicle_id`. Verifikasi dan lengkapi envelope sebelum menyatakan seluruh
field wajib telah dipenuhi. Jangan menyamakan `bus_id` dengan `vehicle_id`
tanpa memastikan kontrak tim.

## 4. Data warehouse

Warehouse PostgreSQL memakai dimensi `dim_date`, `dim_time`, `dim_terminal`,
`dim_route`, dan `dim_bus`; serta fakta `fact_telemetry`, `fact_stop_visit`,
`fact_alert`, dan `fact_data_quality`. Grain dan constraint ada di
`src/storage/postgresql/schema.sql`.

Hasil query performa tujuh hari: TODO — lampirkan output aktual dari
`src/storage/postgresql/queries/route_performance.sql`, termasuk jumlah jadwal,
missed stop, on-time rate, dan rata-rata keterlambatan per rute. Data saat ini
mencakup terminal, bukan halte perantara.

## 5. Data quality

Pipeline memeriksa koordinat hilang/tidak valid, GPS jump, duplikasi
`message_id`, serta pesan terlambat atau tidak berurutan. Aturan penanganan
dan hasil per record dijelaskan di [panduan ETL](src/storage/etl/README.md).

| Jenis data kotor | Disisipkan | Terdeteksi | Ditangani | Bukti run/window |
|---|---:|---:|---:|---|
| Koordinat hilang/tidak valid | TODO | TODO | TODO | TODO |
| GPS jump | TODO | TODO | TODO | TODO |
| Duplikat | TODO | TODO | TODO | TODO |
| Terlambat/tidak berurutan | TODO | TODO | TODO | TODO |

Isi angka dari manifest simulator dan hasil ETL untuk `run_id` serta jendela
waktu yang sama. Jelaskan selisih jumlah bila ada.

## 6. Tantangan signature

Tantangan Varian A meliputi geofence terminal, keterlambatan lebih dari lima
menit, missed stop sesuai aturan proyek, dan deviasi rute setelah dua pembacaan
valid berturut-turut di luar koridor 200 m.

| Uji | Kriteria | Hasil aktual/bukti |
|---|---|---|
| Kedatangan/keberangkatan terminal | Geofence dan satu kunjungan per jadwal | TODO |
| Late/missed stop | >5 menit terlambat; missed setelah grace period | TODO |
| Route deviation | >200 m dua pembacaan valid berurutan | TODO |
| Dashboard/warehouse | Alert dan metrik historis dapat dibaca | TODO |

## 7. Temuan berbasis data

Tuliskan tiga temuan yang benar-benar dihitung dari hasil backfill tujuh hari.
Sertakan rentang tanggal, query/dashboard yang digunakan, angka, dan
interpretasinya. Jangan menyimpulkan rute terbaik/terburuk sebelum query
memiliki data stop visit yang memadai.

1. TODO — temuan, metrik, rentang data, dan bukti.
2. TODO — temuan, metrik, rentang data, dan bukti.
3. TODO — temuan, metrik, rentang data, dan bukti.

## 8. Pengujian dan keterbatasan

- Uji unit/acceptance yang dijalankan: TODO — perintah dan ringkasan hasil.
- Uji Compose dari awal: TODO — status layanan dan endpoint yang diverifikasi.
- Keterbatasan yang diketahui: data kunjungan saat ini terbatas pada terminal;
  hasil historis, metrik, dan signature harus didukung bukti runtime sebelum
  diklaim berhasil.

## 9. Kontribusi anggota

Cantumkan anggota, NIM, komponen yang dikerjakan, dan bukti commit yang relevan.
Setiap anggota melengkapi refleksinya sendiri di folder `refleksi/`.

## 10. Pernyataan penggunaan AI

Draf: GitHub Copilot digunakan untuk membantu meninjau dan menyusun sebagian
perubahan kode, dokumentasi, dan pengujian. Tim meninjau hasil tersebut dan
bertanggung jawab memahami serta menjelaskan implementasinya. Sesuaikan
pernyataan ini dengan penggunaan AI aktual oleh seluruh anggota sebelum
pengumpulan.
