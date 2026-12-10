-- Stored procedure tahap batch. Dipanggil Cloud Workflows: CALL tvums_lake.sp_xxx(@run_id)
-- Semua procedure idempoten: menjalankan ulang run yang sama menghasilkan keluaran yang sama.

-- ======================================================================
-- Tahap 5/6a  collect_cleaned_batch -> SILVER
-- Padanan filter_cleaned_batch.py + prepare.py: hanya ID komentar yang ada di
-- bronze run ini yang lolos; duplikat at-least-once Pub/Sub dibuang.
-- ======================================================================
CREATE OR REPLACE PROCEDURE `__PROJECT__.tvums_lake.sp_build_silver`(p_run_id STRING)
BEGIN
  ASSERT REGEXP_CONTAINS(p_run_id, r'^[A-Za-z0-9_-]{1,64}$') AS 'run_id tidak valid';

  -- Metadata batch dari source-summary.json (tabel eksternal -> native)
  DELETE FROM `__PROJECT__.tvums_lake.batch_summary` WHERE run_id = p_run_id;
  INSERT INTO `__PROJECT__.tvums_lake.batch_summary`
  SELECT run_id, TIMESTAMP(fetched_at), source, channel, max_videos, max_comments_per_video,
         videos_seen, videos_processed, videos_with_comments, comments,
         SAFE.PARSE_DATE('%F', earliest_comment_date), SAFE.PARSE_DATE('%F', latest_comment_date),
         ARRAY_LENGTH(errors)
  FROM `__PROJECT__.tvums_lake.bronze_summary` WHERE run_id = p_run_id;

  DELETE FROM `__PROJECT__.tvums_lake.batch_videos` WHERE run_id = p_run_id;
  INSERT INTO `__PROJECT__.tvums_lake.batch_videos`
  SELECT s.run_id, v.video_id, v.title, v.comments, v.error
  FROM `__PROJECT__.tvums_lake.bronze_summary` s, UNNEST(s.per_video) v
  WHERE s.run_id = p_run_id;

  DELETE FROM `__PROJECT__.tvums_lake.comments_silver` WHERE run_id = p_run_id;
  INSERT INTO `__PROJECT__.tvums_lake.comments_silver`
  SELECT c.run_id, c.comment_id, c.video_id, c.video_title,
         SAFE.TIMESTAMP(c.published_at), SAFE.PARSE_DATE('%F', c.comment_date), c.text,
         CURRENT_TIMESTAMP()
  FROM `__PROJECT__.tvums_lake.comments_cleaned` c
  WHERE c.run_id = p_run_id
    AND c.comment_id IN (SELECT comment_id FROM `__PROJECT__.tvums_lake.bronze_comments`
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
CREATE OR REPLACE PROCEDURE `__PROJECT__.tvums_lake.sp_build_gold`(p_run_id STRING)
BEGIN
  ASSERT REGEXP_CONTAINS(p_run_id, r'^[A-Za-z0-9_-]{1,64}$') AS 'run_id tidak valid';

  DELETE FROM `__PROJECT__.tvums_lake.comments_labeled` WHERE run_id = p_run_id;
  INSERT INTO `__PROJECT__.tvums_lake.comments_labeled`
  WITH lex AS (
    SELECT LOWER(TRIM(term)) AS term, ANY_VALUE(kind) AS kind, ANY_VALUE(polarity) AS polarity
    FROM `__PROJECT__.tvums_lake.lexicon` GROUP BY 1
  ),
  tokens AS (
    SELECT s.comment_id, tok, pos
    FROM `__PROJECT__.tvums_lake.comments_silver` s,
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
  FROM `__PROJECT__.tvums_lake.comments_silver` s
  LEFT JOIN scores sc USING (comment_id)
  WHERE s.run_id = p_run_id;

  DELETE FROM `__PROJECT__.tvums_lake.sentiment_daily_runs` WHERE run_id = p_run_id;
  INSERT INTO `__PROJECT__.tvums_lake.sentiment_daily_runs`
  SELECT run_id, comment_date, video_id, sentiment, COUNT(*)
  FROM `__PROJECT__.tvums_lake.comments_labeled`
  WHERE run_id = p_run_id
  GROUP BY 1, 2, 3, 4;

  -- Ekspor CSV gold (format pertukaran, padanan sentiment_daily.csv di HDFS gold-spark).
  EXECUTE IMMEDIATE FORMAT("""
    EXPORT DATA OPTIONS (
      uri = 'gs://__BUCKET__/gold/%s/sentiment_daily-*.csv',
      format = 'CSV', overwrite = TRUE, header = TRUE)
    AS SELECT run_id, date, video_id, sentiment, count
       FROM `__PROJECT__.tvums_lake.sentiment_daily_runs`
       WHERE run_id = '%s'
       ORDER BY date, video_id, sentiment""", p_run_id, p_run_id);
END;

-- ======================================================================
-- Tahap 7  load_postgresql -> SERVING (ganti snapshot dalam SATU transaksi)
-- ======================================================================
CREATE OR REPLACE PROCEDURE `__PROJECT__.tvums_lake.sp_publish_serving`(p_run_id STRING)
BEGIN
  ASSERT REGEXP_CONTAINS(p_run_id, r'^[A-Za-z0-9_-]{1,64}$') AS 'run_id tidak valid';
  ASSERT EXISTS (SELECT 1 FROM `__PROJECT__.tvums_lake.sentiment_daily_runs` WHERE run_id = p_run_id)
    AS 'Gold untuk run ini kosong; snapshot lama tidak diganti';

  BEGIN
    BEGIN TRANSACTION;

    DELETE FROM `__PROJECT__.tvums_serving.tvums_sentiment_daily` WHERE TRUE;
    INSERT INTO `__PROJECT__.tvums_serving.tvums_sentiment_daily`
    SELECT g.date, g.video_id, COALESCE(v.title, g.video_id), g.sentiment, g.count, g.run_id
    FROM `__PROJECT__.tvums_lake.sentiment_daily_runs` g
    LEFT JOIN `__PROJECT__.tvums_lake.batch_videos` v
      ON v.run_id = g.run_id AND v.video_id = g.video_id
    WHERE g.run_id = p_run_id;

    DELETE FROM `__PROJECT__.tvums_serving.tvums_video_snapshot` WHERE TRUE;
    INSERT INTO `__PROJECT__.tvums_serving.tvums_video_snapshot`
    SELECT g.video_id, COALESCE(ANY_VALUE(v.title), g.video_id),
           CONCAT('https://www.youtube.com/watch?v=', g.video_id),
           SUM(g.count),
           SUM(IF(g.sentiment = 'positif', g.count, 0)),
           SUM(IF(g.sentiment = 'netral', g.count, 0)),
           SUM(IF(g.sentiment = 'negatif', g.count, 0)),
           p_run_id
    FROM `__PROJECT__.tvums_lake.sentiment_daily_runs` g
    LEFT JOIN `__PROJECT__.tvums_lake.batch_videos` v
      ON v.run_id = g.run_id AND v.video_id = g.video_id
    WHERE g.run_id = p_run_id
    GROUP BY g.video_id;

    DELETE FROM `__PROJECT__.tvums_serving.tvums_batch_snapshot` WHERE TRUE;
    INSERT INTO `__PROJECT__.tvums_serving.tvums_batch_snapshot`
    SELECT run_id, fetched_at, source, channel, max_videos, max_comments_per_video,
           videos_seen, videos_processed, videos_with_comments, comments,
           earliest_comment_date, latest_comment_date, ingest_errors,
           'kamus v1 (belum divalidasi manual)', CURRENT_TIMESTAMP()
    FROM `__PROJECT__.tvums_lake.batch_summary` WHERE run_id = p_run_id;

    COMMIT TRANSACTION;
  EXCEPTION WHEN ERROR THEN
    ROLLBACK TRANSACTION;
    RAISE USING MESSAGE = FORMAT('Muat serving gagal, snapshot lama dipertahankan: %s', @@error.message);
  END;
END;

-- ======================================================================
-- Tahap 8  verify_dashboard_data: satu angka N di lima titik periksa
-- ======================================================================
CREATE OR REPLACE PROCEDURE `__PROJECT__.tvums_lake.sp_verify`(p_run_id STRING)
BEGIN
  DECLARE source_n, raw_lines, raw_unique, cleaned_n, rejected_n, csv_total, serving_total, snapshot_n INT64;
  DECLARE ok BOOL;
  DECLARE msg STRING;

  SET source_n = (SELECT ANY_VALUE(comments) FROM `__PROJECT__.tvums_lake.batch_summary` WHERE run_id = p_run_id);
  SET (raw_lines, raw_unique) = (SELECT AS STRUCT COUNT(*), COUNT(DISTINCT comment_id)
                                 FROM `__PROJECT__.tvums_lake.bronze_comments` WHERE run_id = p_run_id);
  SET cleaned_n = (SELECT COUNT(DISTINCT comment_id) FROM `__PROJECT__.tvums_lake.comments_silver` WHERE run_id = p_run_id);
  SET rejected_n = (SELECT COUNT(DISTINCT comment_id) FROM `__PROJECT__.tvums_lake.comments_rejected` WHERE run_id = p_run_id);
  SET csv_total = (SELECT COALESCE(SUM(count), 0) FROM `__PROJECT__.tvums_lake.gold_csv` WHERE run_id = p_run_id);
  SET serving_total = (SELECT COALESCE(SUM(count), 0) FROM `__PROJECT__.tvums_serving.tvums_sentiment_daily` WHERE run_id = p_run_id);
  SET snapshot_n = (SELECT ANY_VALUE(comments) FROM `__PROJECT__.tvums_serving.tvums_batch_snapshot` WHERE run_id = p_run_id);

  SET ok = COALESCE(source_n > 0
           AND raw_lines = source_n AND raw_unique = source_n AND cleaned_n = source_n
           AND csv_total = source_n AND serving_total = source_n AND snapshot_n = source_n, FALSE);
  SET msg = FORMAT('N=%t raw=%t/%t cleaned=%t rejected=%t csv=%t serving=%t snapshot=%t',
                   source_n, raw_lines, raw_unique, cleaned_n, rejected_n, csv_total, serving_total, snapshot_n);

  INSERT INTO `__PROJECT__.tvums_serving.tvums_run_audit`
  VALUES (p_run_id, source_n, raw_lines, raw_unique, cleaned_n, rejected_n, csv_total,
          serving_total, snapshot_n, IF(ok, 'OK', 'MISMATCH'), msg, CURRENT_TIMESTAMP());

  ASSERT ok AS 'Checkpoint N tidak cocok';
  SELECT msg AS result;
END;
