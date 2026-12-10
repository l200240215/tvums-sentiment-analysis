-- Tabel lake & serving TV UMS. Placeholder __PROJECT__ dan __BUCKET__ diganti deploy.sh.
-- Lapisan:
--   bronze  : GCS (JSONL mentah) dibaca lewat tabel eksternal, tidak disalin
--   staging : comments_cleaned / comments_rejected (ditulis Pub/Sub BigQuery subscription)
--   silver  : comments_silver (batch bersih, tanpa duplikat, lolos filter ID)
--   gold    : comments_labeled + sentiment_daily_runs (+ ekspor CSV ke GCS gold/)
--   serving : dataset tvums_serving (snapshot yang dibaca dashboard)

-- ---------------------------------------------------------------- BRONZE
CREATE OR REPLACE EXTERNAL TABLE `__PROJECT__.tvums_lake.bronze_comments` (
  comment_id STRING, video_id STRING, video_title STRING, published_at STRING,
  comment_date STRING, text STRING, like_count INT64, run_id STRING,
  fetched_at STRING, source STRING
) OPTIONS (
  format = 'NEWLINE_DELIMITED_JSON',
  uris = ['gs://__BUCKET__/bronze/comments/*'],
  ignore_unknown_values = TRUE
);

CREATE OR REPLACE EXTERNAL TABLE `__PROJECT__.tvums_lake.bronze_summary` (
  run_id STRING, fetched_at STRING, source STRING, channel STRING,
  max_videos INT64, max_comments_per_video INT64,
  videos_seen INT64, videos_processed INT64, videos_with_comments INT64,
  comments INT64, earliest_comment_date STRING, latest_comment_date STRING,
  per_video ARRAY<STRUCT<video_id STRING, title STRING, comments INT64, error STRING, note STRING>>,
  errors ARRAY<STRING>
) OPTIONS (
  format = 'NEWLINE_DELIMITED_JSON',
  uris = ['gs://__BUCKET__/bronze/summary/*'],
  ignore_unknown_values = TRUE
);

-- ---------------------------------------------------------------- STAGING (stream)
CREATE TABLE IF NOT EXISTS `__PROJECT__.tvums_lake.comments_cleaned` (
  run_id STRING, comment_id STRING, video_id STRING, video_title STRING,
  published_at STRING, comment_date STRING, text STRING, cleaned_at STRING
) CLUSTER BY run_id
OPTIONS (description = 'Ditulis Pub/Sub subscription tvums-comments-cleaned-to-bq (padanan Kafka tvums.comments.cleaned). Dapat berisi run lama dan duplikat at-least-once.');

CREATE TABLE IF NOT EXISTS `__PROJECT__.tvums_lake.comments_rejected` (
  run_id STRING, comment_id STRING, video_id STRING, reason STRING, cleaned_at STRING
) CLUSTER BY run_id;

-- ---------------------------------------------------------------- SILVER
CREATE TABLE IF NOT EXISTS `__PROJECT__.tvums_lake.comments_silver` (
  run_id STRING NOT NULL, comment_id STRING NOT NULL, video_id STRING, video_title STRING,
  published_at TIMESTAMP, comment_date DATE, text STRING, silver_at TIMESTAMP
) CLUSTER BY run_id;

-- Metadata batch dalam tabel native (dibaca di dalam transaksi serving).
CREATE TABLE IF NOT EXISTS `__PROJECT__.tvums_lake.batch_summary` (
  run_id STRING NOT NULL, fetched_at TIMESTAMP, source STRING, channel STRING,
  max_videos INT64, max_comments_per_video INT64, videos_seen INT64, videos_processed INT64,
  videos_with_comments INT64, comments INT64, earliest_comment_date DATE, latest_comment_date DATE,
  ingest_errors INT64
);
CREATE TABLE IF NOT EXISTS `__PROJECT__.tvums_lake.batch_videos` (
  run_id STRING NOT NULL, video_id STRING, title STRING, comments INT64, error STRING
) CLUSTER BY run_id;

-- ---------------------------------------------------------------- GOLD
CREATE TABLE IF NOT EXISTS `__PROJECT__.tvums_lake.comments_labeled` (
  run_id STRING NOT NULL, comment_id STRING NOT NULL, video_id STRING, comment_date DATE,
  score INT64, sentiment STRING, matched_terms ARRAY<STRING>
) CLUSTER BY run_id;

CREATE TABLE IF NOT EXISTS `__PROJECT__.tvums_lake.sentiment_daily_runs` (
  run_id STRING NOT NULL, date DATE, video_id STRING, sentiment STRING, count INT64
) CLUSTER BY run_id;

-- CSV gold hasil EXPORT DATA, dibaca balik untuk checkpoint "SUM(count) CSV".
CREATE OR REPLACE EXTERNAL TABLE `__PROJECT__.tvums_lake.gold_csv` (
  run_id STRING, date DATE, video_id STRING, sentiment STRING, count INT64
) OPTIONS (
  format = 'CSV', skip_leading_rows = 1,
  uris = ['gs://__BUCKET__/gold/*']
);

-- ---------------------------------------------------------------- REFERENSI & EVALUASI
CREATE TABLE IF NOT EXISTS `__PROJECT__.tvums_lake.lexicon` (
  term STRING, kind STRING, polarity INT64
) OPTIONS (description = 'Kamus sentimen. Dimuat ulang dari bigquery/lexicon.csv oleh deploy.sh.');

CREATE TABLE IF NOT EXISTS `__PROJECT__.tvums_lake.manual_labels` (
  comment_id STRING NOT NULL, rater STRING, label STRING, labeled_at TIMESTAMP
) OPTIONS (description = 'Label manusia untuk Tugas 6 (confusion matrix). label: positif|netral|negatif');

-- ---------------------------------------------------------------- SERVING
CREATE TABLE IF NOT EXISTS `__PROJECT__.tvums_serving.tvums_sentiment_daily` (
  date DATE, video_id STRING, video_title STRING, sentiment STRING, count INT64, run_id STRING
) PARTITION BY date
OPTIONS (require_partition_filter = FALSE);

CREATE TABLE IF NOT EXISTS `__PROJECT__.tvums_serving.tvums_video_snapshot` (
  video_id STRING, video_title STRING, video_url STRING, comment_count INT64,
  positive_count INT64, neutral_count INT64, negative_count INT64, run_id STRING
);

CREATE TABLE IF NOT EXISTS `__PROJECT__.tvums_serving.tvums_batch_snapshot` (
  run_id STRING, fetched_at TIMESTAMP, source STRING, channel STRING,
  max_videos INT64, max_comments_per_video INT64, videos_seen INT64, videos_processed INT64,
  videos_with_comments INT64, comments INT64, earliest_comment_date DATE,
  latest_comment_date DATE, ingest_errors INT64, model STRING, loaded_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS `__PROJECT__.tvums_serving.tvums_run_audit` (
  run_id STRING, source_n INT64, raw_lines INT64, raw_unique_ids INT64,
  cleaned_unique INT64, rejected INT64, csv_total INT64, serving_total INT64,
  snapshot_comments INT64, status STRING, message STRING, verified_at TIMESTAMP
) OPTIONS (description = 'Riwayat rekonsiliasi lima checkpoint N per run (padanan result.json).');
