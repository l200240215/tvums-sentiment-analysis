"""Cloud Run Job `tvums-ingest`: padanan task ingest_public_comments + publish_kafka_raw.

Mode (argumen pertama):
  ingest   Ambil komentar publik kanal YouTube -> GCS bronze
             gs://<bucket>/bronze/comments/<RUN_ID>/comments.jsonl
             gs://<bucket>/bronze/summary/<RUN_ID>/source-summary.json
  publish  Baca comments.jsonl run tersebut dan kirim tiap baris sebagai satu
           event ke Pub/Sub topik mentah (padanan Kafka tvums.comments.raw).

Variabel lingkungan:
  RUN_ID (wajib), LAKE_BUCKET (wajib), GOOGLE_CLOUD_PROJECT / PROJECT_ID,
  SOURCE=youtube_api|ytdlp, CHANNEL_HANDLE=@tvums, MAX_VIDEOS=80,
  MAX_COMMENTS_PER_VIDEO=50, COMMENT_ORDER=relevance|time,
  YOUTUBE_API_KEY (disuntik dari Secret Manager), RAW_TOPIC=tvums-comments-raw
"""
from __future__ import annotations

import json
import logging
import os
import sys
from datetime import datetime, timezone

from sources import fetch_comments

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("tvums-ingest")


def env(name: str, default: str | None = None) -> str:
    val = os.environ.get(name, default)
    if val is None or val == "":
        raise SystemExit(f"Variabel lingkungan {name} wajib diisi")
    return val


def bronze_paths(run_id: str) -> tuple[str, str]:
    return (
        f"bronze/comments/{run_id}/comments.jsonl",
        f"bronze/summary/{run_id}/source-summary.json",
    )


def build_summary(run_id: str, cfg: dict, fetched_at: str, per_video: list[dict],
                  rows: list[dict], errors: list[str]) -> dict:
    dates = sorted(r["comment_date"] for r in rows)
    return {
        "run_id": run_id,
        "fetched_at": fetched_at,
        "source": cfg["source"],
        "channel": cfg["channel"],
        "max_videos": cfg["max_videos"],
        "max_comments_per_video": cfg["max_comments_per_video"],
        "videos_seen": len(per_video),
        "videos_processed": sum(1 for v in per_video if not v.get("error")),
        "videos_with_comments": sum(1 for v in per_video if v["comments"] > 0),
        "comments": len(rows),
        "earliest_comment_date": dates[0] if dates else None,
        "latest_comment_date": dates[-1] if dates else None,
        "per_video": per_video,
        "errors": errors,
    }


def do_ingest(run_id: str) -> None:
    from google.cloud import storage

    cfg = {
        "source": os.environ.get("SOURCE", "youtube_api"),
        "channel": os.environ.get("CHANNEL_HANDLE", "@tvums"),
        "max_videos": int(os.environ.get("MAX_VIDEOS", "80")),
        "max_comments_per_video": int(os.environ.get("MAX_COMMENTS_PER_VIDEO", "50")),
        "order": os.environ.get("COMMENT_ORDER", "relevance"),
    }
    fetched_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    per_video, rows, errors = fetch_comments(cfg, api_key=os.environ.get("YOUTUBE_API_KEY"))

    # Satu ID komentar hanya boleh muncul sekali dalam satu batch.
    seen: set[str] = set()
    unique_rows = []
    for r in rows:
        if r["comment_id"] in seen:
            continue
        seen.add(r["comment_id"])
        r.update(run_id=run_id, fetched_at=fetched_at, source=cfg["source"])
        unique_rows.append(r)

    summary = build_summary(run_id, cfg, fetched_at, per_video, unique_rows, errors)
    if summary["comments"] == 0:
        # Sesuai modul: hentikan sebelum tahap antrean bila tidak ada batch yang dapat diaudit.
        log.error("comments=0; errors=%s", errors[:5])
        raise SystemExit("Tidak ada komentar terambil; pipeline dihentikan sebelum Pub/Sub")

    bucket = storage.Client().bucket(env("LAKE_BUCKET"))
    comments_path, summary_path = bronze_paths(run_id)
    body = "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in unique_rows)
    bucket.blob(comments_path).upload_from_string(body, content_type="application/x-ndjson")
    # Satu baris JSON agar dapat dibaca tabel eksternal BigQuery (NEWLINE_DELIMITED_JSON).
    bucket.blob(summary_path).upload_from_string(
        json.dumps(summary, ensure_ascii=False) + "\n", content_type="application/json")
    log.info("N=%d komentar dari %d/%d video -> gs://%s/%s",
             summary["comments"], summary["videos_with_comments"], summary["videos_seen"],
             bucket.name, comments_path)
    print(json.dumps({k: summary[k] for k in ("run_id", "comments", "videos_seen",
                                              "videos_processed", "videos_with_comments")}))


def do_publish(run_id: str) -> None:
    from google.cloud import pubsub_v1, storage

    project = os.environ.get("GOOGLE_CLOUD_PROJECT") or env("PROJECT_ID")
    topic = pubsub_v1.PublisherClient.topic_path(project, os.environ.get("RAW_TOPIC", "tvums-comments-raw"))
    comments_path, _ = bronze_paths(run_id)
    text = storage.Client().bucket(env("LAKE_BUCKET")).blob(comments_path).download_as_text()
    lines = [ln for ln in text.splitlines() if ln.strip()]

    publisher = pubsub_v1.PublisherClient()
    futures = []
    for ln in lines:
        rec = json.loads(ln)
        futures.append(publisher.publish(topic, ln.encode("utf-8"), run_id=run_id,
                                         comment_id=str(rec.get("comment_id", ""))))
    for f in futures:
        f.result(timeout=120)
    log.info("Terkirim %d event ke %s", len(futures), topic)
    print(json.dumps({"run_id": run_id, "published": len(futures)}))


def main(argv: list[str]) -> None:
    mode = argv[1] if len(argv) > 1 else "ingest"
    run_id = env("RUN_ID")
    if mode == "ingest":
        do_ingest(run_id)
    elif mode == "publish":
        do_publish(run_id)
    else:
        raise SystemExit(f"Mode tidak dikenal: {mode}")


if __name__ == "__main__":
    main(sys.argv)
