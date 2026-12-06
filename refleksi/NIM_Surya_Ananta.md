# Refleksi Individu — Proyek Akhir PID-C-05

- **Nama:** Surya Ananta
- **NIM:** `[ISI_NIM_ANDA]` *(ubah juga nama berkas menjadi `<NIM>_Surya_Ananta.md` sebelum pengumpulan)*
- **Kelompok / Topik:** PID-C-05 — Topik 4 (*Fleet Telematics*), Varian A (Bus Kota)
- **Peran Utama:** *Domain Route, Signature, KPI & Dashboard*

---

## 1. Kontribusi Teknis Utama

Pada proyek PID-C-05 ini saya berfokus pada pemodelan rute bus kota Malang Raya, aturan bisnis tantangan *signature* Varian A, perhitungan KPI *windowed*, dan antarmuka visualisasi dashboard:

1. **Master Data Rute, Halte & Jadwal (`src/database/mysql-init.sql`):**
   - Menyusun skema dan *seed* MySQL untuk 2 koridor (`MLG-01` Hamid Rusdi–Batu dan `MLG-02` Talangagung–Madyopuro), 11 halte representatif, 26 urutan kunjungan pulang-pergi (`route_stops`), dan 20 jadwal armada (`bus_schedules`) menggunakan geometri jalan OpenStreetMap/OSRM.
2. **Deteksi Signature Varian A (`src/bus_pipeline/signature.py`, `src/database/signature.sql`):**
   - Mengimplementasikan perhitungan jarak Haversine untuk *geofence* halte 50 m (`arrival` dan `departure`), deteksi keterlambatan `late_arrival` (> 5 menit dari jadwal trip), deteksi `missed_stop` (> 10 menit melewati jadwal tanpa kedatangan), serta deteksi `route_deviation` (> 200 m dari segmen koridor selama minimal 2 pembacaan GPS valid berturut-turut beserta resolusinya).
3. **KPI Streaming Window 1 & 15 Menit (`src/bus_pipeline/kpi.py`):**
   - Menghitung kecepatan rata-rata serta jumlah bus bergerak (`> 1` km/jam) dan berhenti (`<= 1` km/jam) pada jendela waktu 1 menit dan 15 menit.
4. **Dashboard Flask + Leaflet Real-time & Historis (`src/bus_pipeline/dashboard.py`, `templates/index.html`):**
   - Membangun peta interaktif yang menampilkan marker 20 bus, 11 halte + lingkaran geofence 50 m, garis koridor berwarna (biru untuk `MLG-01`, oranye untuk `MLG-02`), feed event/alert signature, kartu KPI 1/15 menit, panel kualitas data *live* vs *batch*, perbandingan performa rute 7 hari (terbaik vs terburuk), serta mekanisme *fallback* daftar bus apabila *tile* peta gagal dimuat.

---

## 2. Kendala Teknis & Solusi

1. **Mencegah Banjir Alert Palsu pada Batas Geofence dan Koridor Rute:**
   - *Kendala:* Pembacaan GPS yang berada dekat batas radius halte atau satu titik GPS yang sedikit melenceng dapat memicu event datang-pergi berulang atau alert deviasi palsu.
   - *Solusi:* Menyimpan `SignatureState` per bus (`initialized`, `active_stop_id`, `deviation_readings`, `deviation_active`) sehingga pembacaan pertama hanya menginisialisasi state, alert deviasi wajib memenuhi 2 titik valid berturut-turut `> 200 m`, dan indeks parsial unik di PostgreSQL menjamin hanya satu alert deviasi terbuka per ekskursi.
2. **Perhitungan On-Time Rate yang Jujur terhadap Halte Terlewat (*Missed Stops*):**
   - *Kendala:* Jika ketepatan waktu hanya dihitung dari bus yang berhasil tiba di halte, bus yang macet parah atau melewatkan halte justru tidak mengurangi skor ketepatan waktu rute.
   - *Solusi:* Memasukkan seluruh `missed_stops` ke dalam penyebut `scheduled_stops` dan menandainya sebagai tidak tepat waktu (`on_time_rate = on_time_stops / scheduled_stops`), sehingga perbedaan keandalan antara `MLG-01` (`93,01%`) dan `MLG-02` (`59,30%`) terlihat objektif di dashboard.

---

## 3. Pembelajaran Utama

- Mempelajari bagaimana aturan geometris domain transportasi (rumus Haversine, proyeksi jarak titik ke segmen garis koridor, dan histeresis 2 pembacaan berturut-turut) diterapkan secara konsisten baik di jalur *stream processing* maupun *batch analytics*.
- Memahami cara merancang dashboard operasional yang tetap informatif saat terjadi gangguan jaringan eksternal (seperti ketiadaan *tile* OpenStreetMap) dengan memisahkan API data internal dari penyedia peta pihak ketiga.
