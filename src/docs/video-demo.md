# Rencana Rekaman Demo (maksimal 5 menit)

Gunakan alur ini sebagai panduan, bukan bukti bahwa layanan telah berjalan.
Rekam hanya setelah setiap endpoint dan tampilan yang akan diperlihatkan
benar-benar berhasil pada komputer sendiri. Jangan tampilkan isi `.env`,
kredensial pribadi, atau terminal yang memuat rahasia.

| Waktu | Tampilkan | Narasi/bukti |
|---|---|---|
| 0:00–0:20 | Judul dan konteks proyek | PID-C-05, Topik 4 Varian A, masalah yang diselesaikan |
| 0:20–0:55 | Diagram arsitektur | Alur simulator → MQTT → Kafka → Spark, MongoDB, MySQL, Airflow/ETL, PostgreSQL, dashboard |
| 0:55–1:25 | Terminal Compose | Jalankan `docker compose ps`; tunjukkan status layanan yang benar-benar sehat |
| 1:25–2:20 | Dashboard Flask | Tunjukkan posisi armada, KPI, alert, dan satu view historis; catat URL yang berhasil |
| 2:20–3:10 | Data quality/signature | Tunjukkan satu bukti run: manifest/injeksi, hasil deteksi, dan contoh alert signature |
| 3:10–4:10 | Airflow dan warehouse | Tunjukkan DAG/run yang sukses serta query hasil untuk periode tujuh hari |
| 4:10–4:45 | Ringkasan hasil | Sebutkan tiga temuan yang sudah dihitung dan keterbatasan data terminal |
| 4:45–5:00 | Penutup | Ringkas cara menjalankan proyek dan lokasi README/laporan |

## Persiapan singkat

1. Pastikan Docker Desktop berjalan dan `.env` lokal sudah dibuat dari
   `src/.env.example` tanpa menimpa kredensial yang sudah ada.
2. Dari root repo, jalankan `docker compose up --build -d`, lalu periksa
   `docker compose ps` dan log layanan yang belum sehat.
3. Verifikasi dashboard di `http://localhost:5001`, Airflow di
   `http://localhost:18080`, dan Grafana di `http://localhost:3000`.
4. Siapkan manifest/hasil ETL dan query tujuh hari yang sudah berhasil; jangan
   trigger backfill besar atau DAG saat sedang merekam.
5. Tutup jendela yang memuat token/password, rekam layar dan suara, lalu
   pastikan durasi tidak lebih dari lima menit.

Jika pipeline belum stabil, tunda rekaman demo end-to-end. Jangan mengganti
langkah yang gagal dengan output contoh seolah-olah berasal dari runtime proyek.
