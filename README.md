# Pipeline analitik sentimen komentar TV UMS di Google Cloud

Versi terkelola (managed) dari pipeline lab Materi 08. Setiap komponen lab dipetakan ke layanan Google Cloud
(slide 38), dengan kontrak data yang sama: **satu angka N harus sama di lima titik periksa**.

```
Cloud Scheduler (08.00 WIB)
  └─> Cloud Workflows  tvums-daily-pipeline  (8 task berurutan, retry 1x / 5 menit)
        1 check_services
        2 ingest_public_comments  Cloud Run Job tvums-ingest  ──> GCS bronze/comments/<run>/comments.jsonl
                                                                   GCS bronze/summary/<run>/source-summary.json
        3 ensure_cleaning         cek Cloud Run tvums-cleaner + subscription aktif
        4 publish_raw             Cloud Run Job ──> Pub/Sub tvums-comments-raw
                                       └─push─> Cloud Run tvums-cleaner (stream, per event)
                                                 ├─> Pub/Sub tvums-comments-cleaned ──BQ subscription──> tvums_lake.comments_cleaned
                                                 └─> Pub/Sub tvums-comments-rejected ─BQ subscription──> tvums_lake.comments_rejected
        5 collect_cleaned_batch   tunggu N event; filter ID batch ──> tvums_lake.comments_silver   (assert = N)
        6 bigquery_silver_gold    label kamus + agregasi ──> tvums_lake.sentiment_daily_runs
                                  EXPORT DATA ──> GCS gold/<run>/sentiment_daily-*.csv            (assert SUM = N)
        7 load_serving            1 transaksi ──> tvums_serving.tvums_sentiment_daily / video / batch snapshot
        8 verify_dashboard_data   5 checkpoint N ──> tvums_serving.tvums_run_audit + GCS runs/<run>/result.json
  Dashboard: Looker Studio (membaca view tvums_serving.v_*)  ·  opsional: Cloud Run tvums-dashboard
```

| Fungsi | Lab (on-premise) | Google Cloud di sini | Catatan |
|---|---|---|---|
| Orkestrasi | Airflow (8 task, cron 0 1 * * * UTC) | Cloud Scheduler + Cloud Workflows | Composer (Airflow terkelola) juga bisa, tetapi ±US$300+/bulan |
| Ingestion | yt-dlp di AnalyticsNode | Cloud Run Job `tvums-ingest` | default YouTube Data API (resmi); `SOURCE=ytdlp` tersedia |
| Antrean event | Kafka raw/cleaned | Pub/Sub raw/cleaned/rejected | retensi 7 hari, at-least-once |
| Stream | Flink SQL | Cloud Run `tvums-cleaner` (push) | Dataflow = padanan langsung, tetapi worker streaming 24 jam ±US$50+/bulan |
| Data lake | HDFS bronze/silver/gold | GCS (bronze, gold CSV) + BigQuery (silver, gold) | lifecycle hapus bronze 180 hari |
| Batch | Spark pada YARN | BigQuery stored procedure | Dataproc Serverless bisa dipakai untuk materi Spark |
| Tabel saji | PostgreSQL | BigQuery `tvums_serving` | penggantian snapshot dalam satu transaksi |
| Dashboard | Grafana | Looker Studio (opsional: Cloud Run `tvums-dashboard`, `DEPLOY_DASHBOARD="true"`) | |
| Cek host | Ansible | tidak diperlukan (serverless) | `check_services` memeriksa layanan |

Perkiraan biaya untuk 1 run/hari dan ratusan komentar: di bawah US$1/bulan (umumnya masih dalam kuota gratis
Cloud Run, Pub/Sub, BigQuery, Workflows, dan Scheduler).

## Deploy (Cloud Shell)

```bash
cp config.env.example config.env     # isi PROJECT_ID
bash deploy.sh                       # ±10 menit; meminta YouTube API key sekali (disimpan di Secret Manager)
bash run_now.sh                      # jalankan satu batch sekarang dan tampilkan rekonsiliasi N
```

Prasyarat: project dengan billing aktif, peran Owner/Editor, dan YouTube Data API key
(Console > APIs & Services > Credentials > Create credentials > API key; batasi ke *YouTube Data API v3*).

## Uji lokal tanpa cloud

```bash
python3 local/make_synthetic.py local/data/comments.jsonl local/data/source-summary.json
python3 local/run_local.py local/data/comments.jsonl local/data/source-summary.json local/out
python3 -m unittest discover -s tests -v
```

Data `source=synthetic` bukan temuan kanal TV UMS.

## Kamus sentimen

`bigquery/lexicon.csv` berisi 11 kata positif, 9 kata negatif, dan kata negasi (pembalik 2 token ke belakang).
Ganti dengan isi kamus `mapper.py` lab bila ingin hasil identik, lalu muat ulang:
`bq load --replace --source_format=CSV --skip_leading_rows=1 PROJECT:tvums_lake.lexicon bigquery/lexicon.csv term:STRING,kind:STRING,polarity:INTEGER`.
Logika yang sama ada di `common/sentiment.py` (acuan uji) dan `sp_build_gold` (BigQuery).

## Evaluasi klasifikasi (Tugas 6)

Isi `tvums_lake.manual_labels` (comment_id, rater, label) untuk ≥30 komentar, lalu baca
`tvums_lake.v_eval_confusion` (label manusia × label kamus) dan `tvums_lake.v_eval_metrics` (precision, recall per kelas).

## Privasi

Nama/akun penulis tidak disimpan. Teks komentar hanya ada di bronze (GCS, dihapus otomatis setelah
`BRONZE_RETENTION_DAYS`) dan silver (BigQuery). Dashboard hanya menampilkan agregat. API key di Secret Manager.
