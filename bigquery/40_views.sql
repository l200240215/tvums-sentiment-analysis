-- View untuk Looker Studio / dashboard. Placeholder __PROJECT__ diganti deploy.sh.

CREATE OR REPLACE VIEW `__PROJECT__.tvums_serving.v_sentiment_daily` AS
SELECT date, DATE_TRUNC(date, MONTH) AS month, video_id, video_title,
       CONCAT('https://www.youtube.com/watch?v=', video_id) AS video_url,
       sentiment, count, run_id
FROM `__PROJECT__.tvums_serving.tvums_sentiment_daily`;

CREATE OR REPLACE VIEW `__PROJECT__.tvums_serving.v_kpi` AS
SELECT SUM(count) AS komentar,
       COUNT(DISTINCT video_id) AS video,
       SAFE_DIVIDE(SUM(IF(sentiment = 'positif', count, 0)), SUM(count)) AS pct_positif,
       SAFE_DIVIDE(SUM(IF(sentiment = 'netral', count, 0)), SUM(count)) AS pct_netral,
       SAFE_DIVIDE(SUM(IF(sentiment = 'negatif', count, 0)), SUM(count)) AS pct_negatif
FROM `__PROJECT__.tvums_serving.tvums_sentiment_daily`;

-- Top 10: urut jumlah komentar terambil, pemecah seri = komentar negatif (seperti Grafana lab)
CREATE OR REPLACE VIEW `__PROJECT__.tvums_serving.v_video_top` AS
SELECT *, ROW_NUMBER() OVER (ORDER BY comment_count DESC, negative_count DESC, video_id) AS peringkat
FROM `__PROJECT__.tvums_serving.tvums_video_snapshot`;

CREATE OR REPLACE VIEW `__PROJECT__.tvums_serving.v_video_negative_review` AS
SELECT * FROM `__PROJECT__.tvums_serving.tvums_video_snapshot`
WHERE negative_count > 0;

CREATE OR REPLACE VIEW `__PROJECT__.tvums_serving.v_batch_quality` AS
SELECT run_id, fetched_at, DATETIME(fetched_at, 'Asia/Jakarta') AS fetched_at_wib,
       source, channel, videos_seen, videos_processed, videos_with_comments, comments,
       earliest_comment_date, latest_comment_date, max_videos, max_comments_per_video,
       ingest_errors, model
FROM `__PROJECT__.tvums_serving.tvums_batch_snapshot`;

-- Evaluasi klasifikasi (Tugas 6): label manusia x label kamus
CREATE OR REPLACE VIEW `__PROJECT__.tvums_lake.v_eval_confusion` AS
WITH model AS (
  SELECT comment_id, ANY_VALUE(sentiment HAVING MAX run_id) AS predicted
  FROM `__PROJECT__.tvums_lake.comments_labeled` GROUP BY comment_id
)
SELECT h.label AS actual, m.predicted, COUNT(*) AS n
FROM `__PROJECT__.tvums_lake.manual_labels` h
JOIN model m USING (comment_id)
GROUP BY 1, 2;

CREATE OR REPLACE VIEW `__PROJECT__.tvums_lake.v_eval_metrics` AS
WITH c AS (SELECT * FROM `__PROJECT__.tvums_lake.v_eval_confusion`),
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
