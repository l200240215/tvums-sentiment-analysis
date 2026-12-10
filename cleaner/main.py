"""Cloud Run service `tvums-cleaner`: pembersih stream (padanan job Flink SQL).

Pub/Sub push subscription `tvums-comments-raw-to-cleaner` mengirim tiap event
ke POST /pubsub. Event valid diteruskan ke topik `tvums-comments-cleaned`
(BigQuery subscription menulisnya ke tvums_lake.comments_cleaned); event tidak
valid ke `tvums-comments-rejected`. Layanan berjalan kontinu (skala ke nol saat
tidak ada event) tetapi hanya menerima data saat batch harian dipublikasikan.
"""
from __future__ import annotations

import base64
import json
import logging
import os

from flask import Flask, request
from google.cloud import pubsub_v1

from cleaning import clean_record

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("tvums-cleaner")

PROJECT = os.environ.get("PROJECT_ID") or os.environ.get("GOOGLE_CLOUD_PROJECT")
CLEANED = os.environ.get("CLEANED_TOPIC", "tvums-comments-cleaned")
REJECTED = os.environ.get("REJECTED_TOPIC", "tvums-comments-rejected")

app = Flask(__name__)
_publisher = None


def publisher() -> pubsub_v1.PublisherClient:
    global _publisher
    if _publisher is None:
        _publisher = pubsub_v1.PublisherClient()
    return _publisher


@app.get("/health")
def healthz():
    return {"status": "ok"}


@app.post("/pubsub")
def handle():
    envelope = request.get_json(silent=True) or {}
    msg = envelope.get("message") or {}
    try:
        rec = json.loads(base64.b64decode(msg.get("data", "")).decode("utf-8"))
        if not isinstance(rec, dict):
            raise ValueError("bukan objek JSON")
    except Exception as exc:  # noqa: BLE001
        rec = {"run_id": (msg.get("attributes") or {}).get("run_id", ""),
               "comment_id": (msg.get("attributes") or {}).get("comment_id", "")}
        ok, out = False, {"run_id": rec["run_id"], "comment_id": rec["comment_id"],
                          "video_id": "", "reason": f"json_tidak_valid:{type(exc).__name__}",
                          "cleaned_at": ""}
    else:
        ok, out = clean_record(rec)

    topic = publisher().topic_path(PROJECT, CLEANED if ok else REJECTED)
    # Gagal publish -> 500 -> Pub/Sub mengirim ulang (at-least-once).
    publisher().publish(topic, json.dumps(out, ensure_ascii=False).encode("utf-8"),
                        run_id=out.get("run_id", "")).result(timeout=60)
    if not ok:
        log.warning("ditolak %s: %s", out.get("comment_id"), out.get("reason"))
    return ("", 204)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8080")))
