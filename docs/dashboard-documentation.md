# Dokumentasi Dashboard Fleet Telematics
**Proyek PID-C-05 — Fleet Telematics Bus Kota Malang**

## 1. Pendahuluan

Dashboard Fleet Telematics merupakan antarmuka visualisasi yang digunakan untuk memantau kondisi armada bus kota secara terpusat. Dashboard dirancang untuk menampilkan informasi posisi bus, kondisi operasional armada, performa koridor, riwayat perjalanan, serta notifikasi kejadian.

Sistem ini membantu pengguna memperoleh gambaran mengenai kondisi armada melalui satu halaman pemantauan.

## 2. Teknologi yang Digunakan

Dashboard dikembangkan menggunakan beberapa teknologi berikut:

| Teknologi | Fungsi |
|---|---|
| HTML5 | Menyusun struktur halaman dashboard |
| CSS3 | Mengatur tampilan dan tata letak antarmuka |
| JavaScript | Mengelola interaksi dan pembaruan data |
| Leaflet.js 1.9.4 | Menampilkan peta dan marker posisi bus |
| Flask | Menyediakan halaman dashboard dan integrasi API |
| REST API | Mengambil data operasional dari backend |
| OpenStreetMap | Menyediakan peta dasar |

## 3. Komponen Dashboard

### 3.1 Fleet KPI

Bagian Fleet KPI menampilkan ringkasan kondisi armada, meliputi:

- Total bus yang terdaftar.
- Jumlah bus yang sedang bergerak.
- Jumlah bus yang sedang berhenti.
- Rata-rata kecepatan armada.
- Total penumpang.

Informasi tersebut digunakan untuk memberikan gambaran umum kondisi operasional armada.

### 3.2 Peta Persebaran Bus

Peta menjadi komponen utama untuk memvisualisasikan posisi bus secara geografis menggunakan Leaflet.js dan OpenStreetMap.

Setiap bus ditampilkan menggunakan marker yang diperbarui berdasarkan data posisi dari backend. Warna marker dibedakan berdasarkan koridor:

| Koridor | Warna |
|---|---|
| R-01 | Biru |
| R-02 | Hijau |
| R-03 | Oranye |
| R-04 | Ungu |

Ketika marker dipilih, dashboard menampilkan informasi bus berupa identitas bus, koridor, kecepatan, jumlah penumpang, dan status operasional.

### 3.3 Daftar Status Bus

Komponen ini menampilkan informasi armada berdasarkan data yang diterima dari backend. Informasi yang ditampilkan mencakup identitas bus, koridor, serta status operasionalnya.

### 3.4 KPI Koridor

Bagian ini menyajikan ringkasan performa setiap koridor, seperti rata-rata kecepatan, jumlah bus bergerak, dan jumlah bus berhenti.

Data digunakan untuk memberikan gambaran kondisi operasional masing-masing koridor.

### 3.5 Riwayat Perjalanan

Fitur riwayat perjalanan memungkinkan pengguna memilih bus dan menentukan rentang tanggal untuk melihat rekam perjalanan.

Data perjalanan ditampilkan pada peta menggunakan garis lintasan serta penanda titik awal dan akhir perjalanan.

Rentang pencarian dibatasi maksimal tujuh hari dengan jumlah data maksimal 5.000 titik.

### 3.6 Notifikasi dan Alert

Bagian alert menampilkan informasi kejadian yang diterima dari backend. Informasi yang ditampilkan mencakup jenis kejadian, identitas bus, dan waktu kejadian.

### 3.7 Performa Rute

Bagian performa rute menyajikan informasi operasional setiap koridor, meliputi:

- Tingkat ketepatan waktu.
- Jumlah halte atau titik pemberhentian terjadwal.
- Jumlah pemberhentian yang terlewat.
- Rata-rata keterlambatan dalam detik.

## 4. Integrasi Dashboard dengan Backend

Dashboard menggunakan REST API untuk memperoleh data dari backend Flask.

Endpoint yang digunakan meliputi:

| Endpoint | Fungsi |
|---|---|
| `/api/positions` | Mengambil posisi terkini bus |
| `/api/kpis` | Mengambil ringkasan KPI armada dan koridor |
| `/api/alerts` | Mengambil informasi alert |
| `/api/routes/performance` | Mengambil data performa koridor |
| `/api/buses` | Mengambil daftar bus |
| `/api/history` | Mengambil riwayat perjalanan bus |

Data dari endpoint tersebut digunakan untuk memperbarui komponen dashboard sesuai dengan jenis informasinya.

## 5. Mekanisme Pembaruan Data

Dashboard menerapkan mekanisme pembaruan data secara berkala menggunakan JavaScript.

Interval pembaruan yang digunakan adalah **3 detik**. Mekanisme ini memanggil beberapa endpoint REST API untuk memperbarui posisi bus, KPI, alert, dan performa koridor.

Variabel `isRefreshing` digunakan untuk mencegah proses pembaruan berjalan secara bersamaan. Setelah proses pembaruan selesai, fungsi `setTimeout()` menjadwalkan proses berikutnya.

Dengan mekanisme tersebut, informasi pada dashboard dapat diperbarui tanpa perlu memuat ulang seluruh halaman secara manual.

## 6. Penanganan Kesalahan

Dashboard memiliki mekanisme penanganan kesalahan ketika proses pengambilan data dari backend mengalami kendala.

Setiap proses pembaruan komponen memiliki penanganan kesalahan tersendiri sehingga kegagalan pada satu komponen tidak secara langsung menghentikan seluruh proses pembaruan dashboard.

## 7. Hasil Implementasi

Dashboard Fleet Telematics menyediakan antarmuka pemantauan armada yang menggabungkan informasi posisi geografis, kondisi operasional bus, ringkasan KPI, riwayat perjalanan, notifikasi, dan performa koridor.

Seluruh informasi tersebut disusun dalam satu halaman agar pengguna dapat memperoleh gambaran kondisi armada secara terpusat.

## 8. Keterbatasan Sistem

Beberapa keterbatasan implementasi dashboard meliputi:

1. Pembaruan data masih menggunakan mekanisme polling REST API dengan interval tiga detik.
2. Pembaruan data bergantung pada ketersediaan backend dan respons endpoint API.
3. Informasi yang ditampilkan bergantung pada kelengkapan serta konsistensi data yang dikirimkan backend.
4. Riwayat perjalanan dibatasi pada rentang maksimal tujuh hari dan 5.000 titik data.

## 9. Kesimpulan

Dashboard Fleet Telematics dikembangkan sebagai antarmuka pemantauan armada bus kota yang mengintegrasikan informasi posisi bus, status operasional, KPI, riwayat perjalanan, alert, dan performa koridor.

Penggunaan Flask, REST API, JavaScript, dan Leaflet.js memungkinkan dashboard menyajikan informasi operasional dalam bentuk visualisasi yang terpusat. Mekanisme polling berkala juga memungkinkan pembaruan informasi tanpa memuat ulang halaman secara manual.