# Sistem Pemantauan Arus Transaksi Pasar Kripto Real-Time (BTCUSDT)

Prototipe sistem pemantauan data *real-time* secara *end-to-end* untuk Tugas Besar Mata Kuliah **Pemrosesan Data Real Time (IF2546603)** — S1 Informatika, Universitas Atma Jaya Yogyakarta.

* **Pengembang 1:** [Ricardus Aluisius Igo Adri Wibowo] [230712666]
* **Pengembang 1:** [Eva Wani Alisa] [230712604]
* **Pengembang 1:** [Yoshie Lamria Irene] [230712598]
* **Studi Kasus:** Pilihan 4 — Analisis Arus Transaksi Pasar Kripto (`BTCUSDT`)
* **Basis Data Utama:** PostgreSQL
* **Model Pembanding (Konseptual RPS):** MongoDB

---

## 1. Sumber Data & Atribusi

* **Penyedia Data:** Binance Spot Public Market Data Stream
* **Endpoint WebSocket:** `wss://data-stream.binance.vision:443/ws/btcusdt@aggTrade`
* **Dokumentasi Resmi:** [Binance Spot WebSocket Market Streams](https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams#aggregate-trade-streams)
* **Waktu Sesi Akuisisi Langsung (30 Menit):** 12 Desember 2026, `11:00:08 UTC` s/d `11:30:14 UTC` (`18:00`–`18:30 WIB`), menghasilkan `12.962` *event* unik (`7,18 event/detik`).
* **Pustaka Eksternal yang Digunakan:** `websockets`, `psycopg2-binary`, `python-dotenv`, `pandas`, `streamlit`, `plotly`.

---

## 2. Struktur Repositori

| Berkas | Fungsi |
| :--- | :--- |
| `init_db.sql` | Skrip DDL pembuatan tabel `agg_trades` & `connection_logs`, kunci utama komposit, dan aturan validasi (`CHECK`). |
| `queries.sql` | Kumpulan *query* wajib (latensi median/P95, agregasi per menit, deteksi lonjakan volume 2× median 5 menit, dan indeks B-Tree). |
| `01_test_koneksi.py` | Skrip uji koneksi awal WebSocket Binance & penangkap 5 sampel JSON mentah. |
| `collector.py` | Skrip kolektor asinkron *real-time* dengan validasi skema, *batch insert idempotent*, *auto-reconnect*, dan pencatatan durasi jeda. |
| `02_test_integritas.py` | Skrip uji pengiriman ulang *payload* (duplikasi) dan penolakan *payload* tidak valid (lapisan kolektor & *constraint* PostgreSQL). |
| `03_benchmark_index.py` | Skrip *benchmark* `EXPLAIN ANALYZE` 15× pengulangan (median) sebelum vs sesudah indeks B-Tree serta proyeksi penyimpanan. |
| `dashboard.py` | Aplikasi *dashboard* interaktif berbasis Streamlit yang membaca langsung dari PostgreSQL (termasuk *Mode Replay Cadangan* berlabel). |
| `sample_aktual.json` | Arsip 5 *payload* JSON mentah aktual dari uji sumber awal. |
| `replay_sample.jsonl` | Arsip 500 *event* aktual berlabel `replay_backup` untuk keperluan demo cadangan (*replay*). |
| `collector_session_30min.log` & `session_summary_30min.json` | Log dan ringkasan sesi akuisisi langsung selama 30,10 menit. |
| `integrity_test.log` | Log bukti pengujian duplikasi dan penolakan *payload* tidak valid. |
| `reconnect_test.log` | Log bukti simulasi gangguan koneksi dan pemulihan otomatis (*auto-reconnect*). |
| `benchmark_index.log` | Log hasil *benchmark* indeks (`1,644 ms` → `0,555 ms`, percepatan `2,96×`) dan estimasi kapasitas penyimpanan. |
| `.env.example` | Templat variabel lingkungan koneksi basis data (kata sandi asli tidak disertakan demi keamanan). |

---

## 3. Prasyarat

1. Python 3.10 atau 3.11 (disarankan melalui Anaconda / Conda environment).
2. PostgreSQL (versi 14 ke atas) beserta pgAdmin 4 atau `psql`.
3. Koneksi internet yang dapat mengakses `data-stream.binance.vision:443`.

---

## 4. Langkah Menjalankan Sistem dari Awal

### A. Siapkan Environment & Instal Pustaka
```bash
conda create -n realtime python=3.11 -y
conda activate realtime
pip install -r requirements.txt

B. Siapkan Basis Data PostgreSQL
Buat basis data baru di PostgreSQL bernama tubes_kripto.
Jalankan skrip init_db.sql pada basis data tubes_kripto (melalui pgAdmin 4 Query Tool atau psql).
Salin .env.example menjadi .env, lalu isi kredensial PostgreSQL lokal Anda:
DB_HOST=localhost
DB_PORT=5432
DB_NAME=tubes_kripto
DB_USER=postgres
DB_PASSWORD=password_lokal_anda

C. Uji Koneksi Sumber Data
python 01_test_koneksi.py

D. Jalankan Kolektor Real-Time (Sesi 30 Menit)
python collector.py --minutes 30
(Gunakan --no-replay pada sesi lanjutan agar arsip replay_sample.jsonl tidak tertimpa.)

E. Jalankan Pengujian Integritas & Benchmark Indeks
python 02_test_integritas.py
python 03_benchmark_index.py

F. Jalankan Query Analitis & Dashboard
Buka queries.sql di pgAdmin 4 untuk mengeksekusi query latensi, agregasi per menit, dan deteksi lonjakan volume.
Jalankan dashboard interaktif melalui terminal:
streamlit run dashboard.py
Buka browser pada alamat http://localhost:8501. Untuk menjalankan mode live, aktifkan python collector.py --minutes 5 --no-replay di terminal terpisah dan centang Auto-Refresh setiap 5 detik di sidebar dashboard. Apabila koneksi sumber tidak tersedia, pilih Mode Replay Cadangan (replay_sample.jsonl) di sidebar.


5. Catatan Keamanan & Integritas Data
Berkas .env yang menyimpan kredensial lokal dikecualikan melalui .gitignore dan tidak disertakan dalam repositori ini.
Data cadangan pada replay_sample.jsonl diberi label eksplisit replay_backup, dan mode replay pada dashboard menampilkan peringatan khusus agar selalu terbedakan dari aliran data langsung.