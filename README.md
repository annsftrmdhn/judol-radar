# Judol Radar

Pipeline big data untuk mendeteksi promosi judi online (judol) pada komentar YouTube dan memberi skor risiko pada transaksi simulasi.
Tugas Besar Big Data TA 2026/2027.

Alur data: `YouTube API / generator -> (Kafka) -> Bronze -> Spark -> Silver -> Spark ML dan aturan -> Gold -> PostgreSQL -> Metabase`

## Struktur repo

```
judol-radar/
├── README.md
├── .gitignore
├── requirements.txt
├── docker-compose.yml        # kafka, postgres, metabase, app (Python + Java + Spark lokal)
├── .env.example
├── config/                   # kafka_config.py, oci_config.py, spark_config.py
├── data/                     # sample/, bronze/, silver/, gold/ (isi tidak ikut git)
├── ingestion/                # youtube_collector, transaction_generator, access_log_generator, kafka_producer, kafka_consumer
├── processing/               # spark_cleaning, feature_engineering, data_validation
├── analytics/                # comment_classifier, transaction_risk_scoring, model_evaluation, trend_analysis
├── warehouse/                # schema.sql, load_gold_data.py, analytical_queries.sql
├── dashboard/                # dashboard_documentation.md
├── orchestration/            # airflow_dag.py
├── docs/                     # architecture/, screenshots/, testing/, report/
└── scripts/                  # setup_oci_vm.sh, setup_environment.sh, run_pipeline.sh
```

## Pembagian tugas

| Anggota | Folder | Tanggung jawab |
|---|---|---|
| Annisa | `ingestion/`, `config/` | Pengambilan data, generator data simulasi, Kafka, pengiriman ke OCI |
| Atina | `processing/`, `analytics/` | Spark, preprocessing, klasifikasi komentar, skor risiko transaksi |
| Atika | `warehouse/`, `dashboard/` | PostgreSQL, query analitik, dashboard |
| Semua anggota | `docs/`, `README.md` | Dokumentasi, pengujian, laporan |

## Mulai cepat

### 1. Lingkungan

```bash
bash scripts/setup_environment.sh            # venv, dependensi, .env, folder data
# edit .env: YOUTUBE_API_KEY, POSTGRES_PASSWORD (dan kunci OCI bila memakai Object Storage)
```

Di VM OCI, jalankan dulu `bash scripts/setup_oci_vm.sh` (memasang Docker, swap, dan mengingatkan pengaturan Security List).
Lalu `bash scripts/setup_environment.sh --docker` untuk menyalakan seluruh layanan.

### 2. Jalankan pipeline

```bash
# Tanpa API key: transaksi dan log simulasi + 20.000 komentar sintetis, seluruh tahap sampai warehouse
bash scripts/run_pipeline.sh --rows 500000 --synthetic 20000

# Dengan komentar YouTube sungguhan (butuh YOUTUBE_API_KEY)
bash scripts/run_pipeline.sh --with-youtube

# Satu tahap saja
bash scripts/run_pipeline.sh --stage clean

# Lewat container app (di VM)
RUN_IN_DOCKER=1 bash scripts/run_pipeline.sh
```

Tahap: `generate, collect, stream, spark_stream, clean, features, validate_silver, classify, risk, trends, validate_gold, evaluate, load`.
Tahap `stream` (Kafka) tidak ikut `all`; jalankan terpisah untuk demo velocity.

### Streaming dengan Spark Structured Streaming

`processing/spark_streaming.py` membaca topik Kafka langsung (bukan lewat file), menandai komentar (model MLlib
`gold/models/comment_classifier`, atau skor kata kunci bila model belum dilatih) dan transaksi, serta menghitung
jendela 1 menit per rekening penerima (banyak pengirim berbeda untuk setoran kecil = kandidat penampung).
Hasil masuk ke `gold/stream_*` dan tabel PostgreSQL `stream_comments` dan `stream_receiver_windows` (dengan `--postgres`).

```bash
python processing/spark_streaming.py --postgres                 # terminal 1: jalan terus
python ingestion/kafka_producer.py --source transactions --rate 500 --loop   # terminal 2
```

Bila volume Postgres sudah ada sebelum tabel `stream_*` ditambahkan, jalankan `python warehouse/load_gold_data.py --init --tables top_keywords`
sekali untuk menerapkan `schema.sql` (idempotent).

### 3. Dashboard

Buka `http://<IP-VM>:3000` (Metabase) dan ikuti `dashboard/dashboard_documentation.md`.

## Lapisan data (medallion)

| Layer | Isi |
|---|---|
| `data/bronze/` | Data mentah apa adanya: komentar JSONL, transaksi CSV, log akses, hasil stream Kafka |
| `data/silver/` | Data bersih dan bertipe (Parquet) plus fitur turunan |
| `data/gold/` | Hasil akhir siap analitik: `comments`, `transaction_risk`, `risky_accounts`, tabel tren, model |

Penyimpanan diatur lewat `STORAGE_BACKEND` di `.env`: `local` (folder `data/`) atau `oci` (OCI Object Storage via S3 compatibility API).

## Data Contract (kolom minimum)

| Data | Format | Kolom |
|---|---|---|
| Komentar YouTube | JSON | comment_id, video_id, channel_id, published_at, text, like_count |
| Transaksi simulasi | CSV | transaction_id, timestamp, amount, sender_id, receiver_id, description, channel |
| Log akses simulasi | TXT/CSV | timestamp, ip_hash, path, user_agent, status_code |
| Gold komentar | Parquet/CSV | comment_id, text_clean, predicted_label, confidence, model_version |
| Gold risiko transaksi | Parquet/CSV | transaction_id, risk_score, risk_level, rule_flags |

`processing/data_validation.py` memeriksa kontrak ini dan menulis laporan ke `docs/testing/`.

## Metode singkat

- **Label komentar**: skor kata kunci (termasuk leetspeak, huruf terpisah spasi, URL, nama bergaya) menghasilkan label lemah (weak label) `judol`, `review`, `bukan`.
  Label ini bukan ground truth. Ekspor sampel untuk dicek manual dengan
  `python analytics/comment_classifier.py --export-review 300`, isi kolom `label_manual`, lalu jalankan ulang dengan `--manual-labels <csv>`.
- **Klasifikasi**: Spark MLlib (TF-IDF + Logistic Regression).
- **Risiko transaksi**: aturan berbobot (penampung banyak setoran kecil, penerus cepat, malam hari, kata kunci deposit), skor 0 sampai 100, level `low` / `medium` / `high`.
- **Privasi**: nama akun komentar tidak dipakai setelah bronze (hanya hash); log memakai `ip_hash`.

## Batasan

- Transaksi dan log akses adalah data simulasi, bukan transaksi nyata.
- Label komentar hasil aturan perlu validasi manual sebelum diklaim sebagai ukuran akurasi. Pada data sintetis, metrik komentar terlalu optimistis (label dibuat dari pola yang sama).
- Instagram tidak dipakai: Graph API hanya mengembalikan media milik akun profesional pemilik aplikasi, dan scraping melanggar ketentuan layanan.

## Status pengujian

Sudah dijalankan di lingkungan pengembangan (Python 3.13, Spark 3.5.1 lokal, PostgreSQL 16 lokal):
seluruh tahap `generate` sampai `load`, validasi silver dan gold, 10 query analitik, dan kelima skrip pipeline pada data simulasi.

**Belum diuji** (butuh akses yang tidak tersedia saat pembuatan): API YouTube asli, `kafka_producer.py` dan `kafka_consumer.py` terhadap broker,
backend OCI Object Storage, `docker compose up` penuh, DAG Airflow di Airflow sungguhan, dan skrip `setup_oci_vm.sh`.
Uji bagian ini lebih dulu di VM sebelum hari demo.

`data/sample/` sengaja kosong; data contoh dibuat sesuai kebutuhan dengan `bash scripts/run_pipeline.sh --stage generate --rows 1000 --synthetic 500`.
