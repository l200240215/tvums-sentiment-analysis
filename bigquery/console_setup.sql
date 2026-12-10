-- VERSI KLIK (Console BigQuery). Cara pakai:
-- 1. Buka file ini di Notepad, tekan Ctrl+H, ganti semua tulisan __BUCKET__ dengan nama bucket Anda (Replace All).
-- 2. Salin seluruh isi, tempel ke tab query baru di BigQuery Studio, klik Run.
-- Syarat: dataset tvums_lake dan tvums_serving sudah dibuat di region asia-southeast2.
-- Lapisan:
--   bronze  : GCS (JSONL mentah) dibaca lewat tabel eksternal, tidak disalin
--   staging : comments_cleaned / comments_rejected (ditulis Pub/Sub BigQuery subscription)
--   silver  : comments_silver (batch bersih, tanpa duplikat, lolos filter ID)
--   gold    : comments_labeled + sentiment_daily_runs (+ ekspor CSV ke GCS gold/)
--   serving : dataset tvums_serving (snapshot yang dibaca dashboard)

-- ---------------------------------------------------------------- BRONZE
CREATE OR REPLACE EXTERNAL TABLE `tvums_lake.bronze_comments` (
  comment_id STRING, video_id STRING, video_title STRING, published_at STRING,
  comment_date STRING, text STRING, like_count INT64, run_id STRING,
  fetched_at STRING, source STRING
) OPTIONS (
  format = 'NEWLINE_DELIMITED_JSON',
  uris = ['gs://__BUCKET__/bronze/comments/*'],
  ignore_unknown_values = TRUE
);

CREATE OR REPLACE EXTERNAL TABLE `tvums_lake.bronze_summary` (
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
CREATE TABLE IF NOT EXISTS `tvums_lake.comments_cleaned` (
  run_id STRING, comment_id STRING, video_id STRING, video_title STRING,
  published_at STRING, comment_date STRING, text STRING, cleaned_at STRING
) CLUSTER BY run_id
OPTIONS (description = 'Ditulis Pub/Sub subscription tvums-comments-cleaned-to-bq (padanan Kafka tvums.comments.cleaned). Dapat berisi run lama dan duplikat at-least-once.');

CREATE TABLE IF NOT EXISTS `tvums_lake.comments_rejected` (
  run_id STRING, comment_id STRING, video_id STRING, reason STRING, cleaned_at STRING
) CLUSTER BY run_id;

-- ---------------------------------------------------------------- SILVER
CREATE TABLE IF NOT EXISTS `tvums_lake.comments_silver` (
  run_id STRING NOT NULL, comment_id STRING NOT NULL, video_id STRING, video_title STRING,
  published_at TIMESTAMP, comment_date DATE, text STRING, silver_at TIMESTAMP
) CLUSTER BY run_id;

-- Metadata batch dalam tabel native (dibaca di dalam transaksi serving).
CREATE TABLE IF NOT EXISTS `tvums_lake.batch_summary` (
  run_id STRING NOT NULL, fetched_at TIMESTAMP, source STRING, channel STRING,
  max_videos INT64, max_comments_per_video INT64, videos_seen INT64, videos_processed INT64,
  videos_with_comments INT64, comments INT64, earliest_comment_date DATE, latest_comment_date DATE,
  ingest_errors INT64
);
CREATE TABLE IF NOT EXISTS `tvums_lake.batch_videos` (
  run_id STRING NOT NULL, video_id STRING, title STRING, comments INT64, error STRING
) CLUSTER BY run_id;

-- ---------------------------------------------------------------- GOLD
CREATE TABLE IF NOT EXISTS `tvums_lake.comments_labeled` (
  run_id STRING NOT NULL, comment_id STRING NOT NULL, video_id STRING, comment_date DATE,
  score INT64, sentiment STRING, matched_terms ARRAY<STRING>
) CLUSTER BY run_id;

CREATE TABLE IF NOT EXISTS `tvums_lake.sentiment_daily_runs` (
  run_id STRING NOT NULL, date DATE, video_id STRING, sentiment STRING, count INT64
) CLUSTER BY run_id;

-- CSV gold hasil EXPORT DATA, dibaca balik untuk checkpoint "SUM(count) CSV".
CREATE OR REPLACE EXTERNAL TABLE `tvums_lake.gold_csv` (
  run_id STRING, date DATE, video_id STRING, sentiment STRING, count INT64
) OPTIONS (
  format = 'CSV', skip_leading_rows = 1,
  uris = ['gs://__BUCKET__/gold/*']
);

-- ---------------------------------------------------------------- REFERENSI & EVALUASI
CREATE TABLE IF NOT EXISTS `tvums_lake.lexicon` (
  term STRING, kind STRING, polarity INT64
) OPTIONS (description = 'Kamus sentimen. Dimuat ulang dari bigquery/lexicon.csv oleh deploy.sh.');

CREATE TABLE IF NOT EXISTS `tvums_lake.manual_labels` (
  comment_id STRING NOT NULL, rater STRING, label STRING, labeled_at TIMESTAMP
) OPTIONS (description = 'Label manusia untuk Tugas 6 (confusion matrix). label: positif|netral|negatif');

-- ---------------------------------------------------------------- SERVING
CREATE TABLE IF NOT EXISTS `tvums_serving.tvums_sentiment_daily` (
  date DATE, video_id STRING, video_title STRING, sentiment STRING, count INT64, run_id STRING
) PARTITION BY date
OPTIONS (require_partition_filter = FALSE);

CREATE TABLE IF NOT EXISTS `tvums_serving.tvums_video_snapshot` (
  video_id STRING, video_title STRING, video_url STRING, comment_count INT64,
  positive_count INT64, neutral_count INT64, negative_count INT64, run_id STRING
);

CREATE TABLE IF NOT EXISTS `tvums_serving.tvums_batch_snapshot` (
  run_id STRING, fetched_at TIMESTAMP, source STRING, channel STRING,
  max_videos INT64, max_comments_per_video INT64, videos_seen INT64, videos_processed INT64,
  videos_with_comments INT64, comments INT64, earliest_comment_date DATE,
  latest_comment_date DATE, ingest_errors INT64, model STRING, loaded_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS `tvums_serving.tvums_run_audit` (
  run_id STRING, source_n INT64, raw_lines INT64, raw_unique_ids INT64,
  cleaned_unique INT64, rejected INT64, csv_total INT64, serving_total INT64,
  snapshot_comments INT64, status STRING, message STRING, verified_at TIMESTAMP
) OPTIONS (description = 'Riwayat rekonsiliasi lima checkpoint N per run (padanan result.json).');

-- Stored procedure tahap batch. Dipanggil Cloud Workflows: CALL tvums_lake.sp_xxx(@run_id)
-- Semua procedure idempoten: menjalankan ulang run yang sama menghasilkan keluaran yang sama.

-- ======================================================================
-- Tahap 5/6a  collect_cleaned_batch -> SILVER
-- Padanan filter_cleaned_batch.py + prepare.py: hanya ID komentar yang ada di
-- bronze run ini yang lolos; duplikat at-least-once Pub/Sub dibuang.
-- ======================================================================
CREATE OR REPLACE PROCEDURE `tvums_lake.sp_build_silver`(p_run_id STRING)
BEGIN
  ASSERT REGEXP_CONTAINS(p_run_id, r'^[A-Za-z0-9_-]{1,64}$') AS 'run_id tidak valid';

  -- Metadata batch dari source-summary.json (tabel eksternal -> native)
  DELETE FROM `tvums_lake.batch_summary` WHERE run_id = p_run_id;
  INSERT INTO `tvums_lake.batch_summary`
  SELECT run_id, TIMESTAMP(fetched_at), source, channel, max_videos, max_comments_per_video,
         videos_seen, videos_processed, videos_with_comments, comments,
         SAFE.PARSE_DATE('%F', earliest_comment_date), SAFE.PARSE_DATE('%F', latest_comment_date),
         ARRAY_LENGTH(errors)
  FROM `tvums_lake.bronze_summary` WHERE run_id = p_run_id;

  DELETE FROM `tvums_lake.batch_videos` WHERE run_id = p_run_id;
  INSERT INTO `tvums_lake.batch_videos`
  SELECT s.run_id, v.video_id, v.title, v.comments, v.error
  FROM `tvums_lake.bronze_summary` s, UNNEST(s.per_video) v
  WHERE s.run_id = p_run_id;

  DELETE FROM `tvums_lake.comments_silver` WHERE run_id = p_run_id;
  INSERT INTO `tvums_lake.comments_silver`
  SELECT c.run_id, c.comment_id, c.video_id, c.video_title,
         SAFE.TIMESTAMP(c.published_at), SAFE.PARSE_DATE('%F', c.comment_date), c.text,
         CURRENT_TIMESTAMP()
  FROM `tvums_lake.comments_cleaned` c
  WHERE c.run_id = p_run_id
    AND c.comment_id IN (SELECT comment_id FROM `tvums_lake.bronze_comments`
                         WHERE run_id = p_run_id)
    AND SAFE.PARSE_DATE('%F', c.comment_date) IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY c.comment_id ORDER BY c.cleaned_at) = 1;
END;

-- ======================================================================
-- Tahap 6b  label kamus + agregasi -> GOLD (padanan spark_sentiment.py)
--   token = deret huruf/angka; positif +1, negatif -1;
--   negasi pada 1-2 token sebelumnya membalik polaritas;
--   skor > 0 positif, < 0 negatif, = 0 netral.
-- ======================================================================
CREATE OR REPLACE PROCEDURE `tvums_lake.sp_build_gold`(p_run_id STRING)
BEGIN
  ASSERT REGEXP_CONTAINS(p_run_id, r'^[A-Za-z0-9_-]{1,64}$') AS 'run_id tidak valid';

  DELETE FROM `tvums_lake.comments_labeled` WHERE run_id = p_run_id;
  INSERT INTO `tvums_lake.comments_labeled`
  WITH lex AS (
    SELECT LOWER(TRIM(term)) AS term, ANY_VALUE(kind) AS kind, ANY_VALUE(polarity) AS polarity
    FROM `tvums_lake.lexicon` GROUP BY 1
  ),
  tokens AS (
    SELECT s.comment_id, tok, pos
    FROM `tvums_lake.comments_silver` s,
         UNNEST(REGEXP_EXTRACT_ALL(LOWER(s.text), r'[\p{L}\p{N}]+')) AS tok WITH OFFSET AS pos
    WHERE s.run_id = p_run_id
  ),
  negs AS (
    SELECT t.comment_id, t.pos FROM tokens t JOIN lex l ON l.term = t.tok AND l.kind = 'negation'
  ),
  hits AS (
    SELECT t.comment_id, t.pos, t.tok, l.polarity, LOGICAL_OR(n.pos IS NOT NULL) AS negated
    FROM tokens t
    JOIN lex l ON l.term = t.tok AND l.kind IN ('positive', 'negative')
    LEFT JOIN negs n ON n.comment_id = t.comment_id AND n.pos BETWEEN t.pos - 2 AND t.pos - 1
    GROUP BY t.comment_id, t.pos, t.tok, l.polarity
  ),
  scores AS (
    SELECT comment_id,
           SUM(IF(negated, -polarity, polarity)) AS score,
           ARRAY_AGG(IF(negated, CONCAT('tidak:', tok), tok) ORDER BY pos) AS matched_terms
    FROM hits GROUP BY comment_id
  )
  SELECT s.run_id, s.comment_id, s.video_id, s.comment_date,
         COALESCE(sc.score, 0) AS score,
         CASE WHEN COALESCE(sc.score, 0) > 0 THEN 'positif'
              WHEN COALESCE(sc.score, 0) < 0 THEN 'negatif'
              ELSE 'netral' END AS sentiment,
         COALESCE(sc.matched_terms, ARRAY<STRING>[]) AS matched_terms
  FROM `tvums_lake.comments_silver` s
  LEFT JOIN scores sc USING (comment_id)
  WHERE s.run_id = p_run_id;

  DELETE FROM `tvums_lake.sentiment_daily_runs` WHERE run_id = p_run_id;
  INSERT INTO `tvums_lake.sentiment_daily_runs`
  SELECT run_id, comment_date, video_id, sentiment, COUNT(*)
  FROM `tvums_lake.comments_labeled`
  WHERE run_id = p_run_id
  GROUP BY 1, 2, 3, 4;

  -- Ekspor CSV gold (format pertukaran, padanan sentiment_daily.csv di HDFS gold-spark).
  EXECUTE IMMEDIATE FORMAT("""
    EXPORT DATA OPTIONS (
      uri = 'gs://__BUCKET__/gold/%s/sentiment_daily-*.csv',
      format = 'CSV', overwrite = TRUE, header = TRUE)
    AS SELECT run_id, date, video_id, sentiment, count
       FROM `tvums_lake.sentiment_daily_runs`
       WHERE run_id = '%s'
       ORDER BY date, video_id, sentiment""", p_run_id, p_run_id);
END;

-- ======================================================================
-- Tahap 7  load_postgresql -> SERVING (ganti snapshot dalam SATU transaksi)
-- ======================================================================
CREATE OR REPLACE PROCEDURE `tvums_lake.sp_publish_serving`(p_run_id STRING)
BEGIN
  ASSERT REGEXP_CONTAINS(p_run_id, r'^[A-Za-z0-9_-]{1,64}$') AS 'run_id tidak valid';
  ASSERT EXISTS (SELECT 1 FROM `tvums_lake.sentiment_daily_runs` WHERE run_id = p_run_id)
    AS 'Gold untuk run ini kosong; snapshot lama tidak diganti';

  BEGIN
    BEGIN TRANSACTION;

    DELETE FROM `tvums_serving.tvums_sentiment_daily` WHERE TRUE;
    INSERT INTO `tvums_serving.tvums_sentiment_daily`
    SELECT g.date, g.video_id, COALESCE(v.title, g.video_id), g.sentiment, g.count, g.run_id
    FROM `tvums_lake.sentiment_daily_runs` g
    LEFT JOIN `tvums_lake.batch_videos` v
      ON v.run_id = g.run_id AND v.video_id = g.video_id
    WHERE g.run_id = p_run_id;

    DELETE FROM `tvums_serving.tvums_video_snapshot` WHERE TRUE;
    INSERT INTO `tvums_serving.tvums_video_snapshot`
    SELECT g.video_id, COALESCE(ANY_VALUE(v.title), g.video_id),
           CONCAT('https://www.youtube.com/watch?v=', g.video_id),
           SUM(g.count),
           SUM(IF(g.sentiment = 'positif', g.count, 0)),
           SUM(IF(g.sentiment = 'netral', g.count, 0)),
           SUM(IF(g.sentiment = 'negatif', g.count, 0)),
           p_run_id
    FROM `tvums_lake.sentiment_daily_runs` g
    LEFT JOIN `tvums_lake.batch_videos` v
      ON v.run_id = g.run_id AND v.video_id = g.video_id
    WHERE g.run_id = p_run_id
    GROUP BY g.video_id;

    DELETE FROM `tvums_serving.tvums_batch_snapshot` WHERE TRUE;
    INSERT INTO `tvums_serving.tvums_batch_snapshot`
    SELECT run_id, fetched_at, source, channel, max_videos, max_comments_per_video,
           videos_seen, videos_processed, videos_with_comments, comments,
           earliest_comment_date, latest_comment_date, ingest_errors,
           'kamus v1 (belum divalidasi manual)', CURRENT_TIMESTAMP()
    FROM `tvums_lake.batch_summary` WHERE run_id = p_run_id;

    COMMIT TRANSACTION;
  EXCEPTION WHEN ERROR THEN
    ROLLBACK TRANSACTION;
    RAISE USING MESSAGE = FORMAT('Muat serving gagal, snapshot lama dipertahankan: %s', @@error.message);
  END;
END;

-- ======================================================================
-- Tahap 8  verify_dashboard_data: satu angka N di lima titik periksa
-- ======================================================================
CREATE OR REPLACE PROCEDURE `tvums_lake.sp_verify`(p_run_id STRING)
BEGIN
  DECLARE source_n, raw_lines, raw_unique, cleaned_n, rejected_n, csv_total, serving_total, snapshot_n INT64;
  DECLARE ok BOOL;
  DECLARE msg STRING;

  SET source_n = (SELECT ANY_VALUE(comments) FROM `tvums_lake.batch_summary` WHERE run_id = p_run_id);
  SET (raw_lines, raw_unique) = (SELECT AS STRUCT COUNT(*), COUNT(DISTINCT comment_id)
                                 FROM `tvums_lake.bronze_comments` WHERE run_id = p_run_id);
  SET cleaned_n = (SELECT COUNT(DISTINCT comment_id) FROM `tvums_lake.comments_silver` WHERE run_id = p_run_id);
  SET rejected_n = (SELECT COUNT(DISTINCT comment_id) FROM `tvums_lake.comments_rejected` WHERE run_id = p_run_id);
  SET csv_total = (SELECT COALESCE(SUM(count), 0) FROM `tvums_lake.gold_csv` WHERE run_id = p_run_id);
  SET serving_total = (SELECT COALESCE(SUM(count), 0) FROM `tvums_serving.tvums_sentiment_daily` WHERE run_id = p_run_id);
  SET snapshot_n = (SELECT ANY_VALUE(comments) FROM `tvums_serving.tvums_batch_snapshot` WHERE run_id = p_run_id);

  SET ok = COALESCE(source_n > 0
           AND raw_lines = source_n AND raw_unique = source_n AND cleaned_n = source_n
           AND csv_total = source_n AND serving_total = source_n AND snapshot_n = source_n, FALSE);
  SET msg = FORMAT('N=%t raw=%t/%t cleaned=%t rejected=%t csv=%t serving=%t snapshot=%t',
                   source_n, raw_lines, raw_unique, cleaned_n, rejected_n, csv_total, serving_total, snapshot_n);

  INSERT INTO `tvums_serving.tvums_run_audit`
  VALUES (p_run_id, source_n, raw_lines, raw_unique, cleaned_n, rejected_n, csv_total,
          serving_total, snapshot_n, IF(ok, 'OK', 'MISMATCH'), msg, CURRENT_TIMESTAMP());

  ASSERT ok AS 'Checkpoint N tidak cocok';
  SELECT msg AS result;
END;


CREATE OR REPLACE VIEW `tvums_serving.v_sentiment_daily` AS
SELECT date, DATE_TRUNC(date, MONTH) AS month, video_id, video_title,
       CONCAT('https://www.youtube.com/watch?v=', video_id) AS video_url,
       sentiment, count, run_id
FROM `tvums_serving.tvums_sentiment_daily`;

CREATE OR REPLACE VIEW `tvums_serving.v_kpi` AS
SELECT SUM(count) AS komentar,
       COUNT(DISTINCT video_id) AS video,
       SAFE_DIVIDE(SUM(IF(sentiment = 'positif', count, 0)), SUM(count)) AS pct_positif,
       SAFE_DIVIDE(SUM(IF(sentiment = 'netral', count, 0)), SUM(count)) AS pct_netral,
       SAFE_DIVIDE(SUM(IF(sentiment = 'negatif', count, 0)), SUM(count)) AS pct_negatif
FROM `tvums_serving.tvums_sentiment_daily`;

-- Top 10: urut jumlah komentar terambil, pemecah seri = komentar negatif (seperti Grafana lab)
CREATE OR REPLACE VIEW `tvums_serving.v_video_top` AS
SELECT *, ROW_NUMBER() OVER (ORDER BY comment_count DESC, negative_count DESC, video_id) AS peringkat
FROM `tvums_serving.tvums_video_snapshot`;

CREATE OR REPLACE VIEW `tvums_serving.v_video_negative_review` AS
SELECT * FROM `tvums_serving.tvums_video_snapshot`
WHERE negative_count > 0;

CREATE OR REPLACE VIEW `tvums_serving.v_batch_quality` AS
SELECT run_id, fetched_at, DATETIME(fetched_at, 'Asia/Jakarta') AS fetched_at_wib,
       source, channel, videos_seen, videos_processed, videos_with_comments, comments,
       earliest_comment_date, latest_comment_date, max_videos, max_comments_per_video,
       ingest_errors, model
FROM `tvums_serving.tvums_batch_snapshot`;

-- Evaluasi klasifikasi (Tugas 6): label manusia x label kamus
CREATE OR REPLACE VIEW `tvums_lake.v_eval_confusion` AS
WITH model AS (
  SELECT comment_id, ANY_VALUE(sentiment HAVING MAX run_id) AS predicted
  FROM `tvums_lake.comments_labeled` GROUP BY comment_id
)
SELECT h.label AS actual, m.predicted, COUNT(*) AS n
FROM `tvums_lake.manual_labels` h
JOIN model m USING (comment_id)
GROUP BY 1, 2;

CREATE OR REPLACE VIEW `tvums_lake.v_eval_metrics` AS
WITH c AS (SELECT * FROM `tvums_lake.v_eval_confusion`),
k AS (SELECT kelas FROM UNNEST(['positif', 'netral', 'negatif']) AS kelas)
SELECT kelas,
       SUM(IF(actual = kelas AND predicted = kelas, n, 0)) AS tp,
       SUM(IF(actual != kelas AND predicted = kelas, n, 0)) AS fp,
       SUM(IF(actual = kelas AND predicted != kelas, n, 0)) AS fn,
       SAFE_DIVIDE(SUM(IF(actual = kelas AND predicted = kelas, n, 0)),
                   SUM(IF(predicted = kelas, n, 0))) AS `precision`,
       SAFE_DIVIDE(SUM(IF(actual = kelas AND predicted = kelas, n, 0)),
                   SUM(IF(actual = kelas, n, 0))) AS recall
FROM k CROSS JOIN c
GROUP BY kelas;

-- Kamus sentimen (isi sama dengan bigquery/lexicon.csv)
DELETE FROM `tvums_lake.lexicon` WHERE TRUE;
INSERT INTO `tvums_lake.lexicon` (term, kind, polarity) VALUES
  ('bagus', 'positive', 1),
  ('baik', 'positive', 1),
  ('keren', 'positive', 1),
  ('mantap', 'positive', 1),
  ('hebat', 'positive', 1),
  ('informatif', 'positive', 1),
  ('bermanfaat', 'positive', 1),
  ('inspiratif', 'positive', 1),
  ('sukses', 'positive', 1),
  ('semangat', 'positive', 1),
  ('bangga', 'positive', 1),
  ('buruk', 'negative', -1),
  ('jelek', 'negative', -1),
  ('kecewa', 'negative', -1),
  ('gagal', 'negative', -1),
  ('salah', 'negative', -1),
  ('parah', 'negative', -1),
  ('lambat', 'negative', -1),
  ('sedih', 'negative', -1),
  ('bohong', 'negative', -1),
  ('tidak', 'negation', 0),
  ('tak', 'negation', 0),
  ('bukan', 'negation', 0),
  ('belum', 'negation', 0),
  ('kurang', 'negation', 0),
  ('gak', 'negation', 0),
  ('nggak', 'negation', 0),
  ('enggak', 'negation', 0),
  ('ga', 'negation', 0);
