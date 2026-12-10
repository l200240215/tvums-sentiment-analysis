"""Cloud Run service `tvums-dashboard`: dashboard sentimen TV UMS (padanan Grafana).

Dashboard hanya MEMBACA dataset tvums_serving (snapshot yang dimuat dalam satu
transaksi). Data per hari x video x sentimen berukuran kecil, sehingga tabel
dibaca sekali (cache 5 menit) lalu diagregasi di sini sesuai filter.

DATA_BACKEND=bigquery (default) | sample (baca sample_data.json untuk uji lokal)
"""
from __future__ import annotations

import json
import os
import threading
import time
from collections import defaultdict
from datetime import date, datetime
from pathlib import Path

from flask import Flask, jsonify, request, send_from_directory

HERE = Path(__file__).resolve().parent
PROJECT = os.environ.get("PROJECT_ID") or os.environ.get("GOOGLE_CLOUD_PROJECT")
BQ_LOCATION = os.environ.get("BQ_LOCATION", "asia-southeast2")
BACKEND = os.environ.get("DATA_BACKEND", "bigquery")
CACHE_TTL = int(os.environ.get("CACHE_TTL_SECONDS", "300"))
SENTIMENTS = ("positif", "netral", "negatif")

app = Flask(__name__, static_folder=str(HERE / "static"), static_url_path="/static")
_cache: dict = {"at": 0.0, "data": None}
_lock = threading.Lock()


# ------------------------------------------------------------------ loading
def _json_default(v):
    if isinstance(v, (date, datetime)):
        return v.isoformat()
    raise TypeError(type(v))


def _load_bigquery() -> dict:
    from google.cloud import bigquery

    client = bigquery.Client(project=PROJECT, location=BQ_LOCATION)

    def rows(sql: str) -> list[dict]:
        return [dict(r) for r in client.query(sql).result()]

    ds = f"`{PROJECT}.tvums_serving"
    return json.loads(json.dumps({
        "daily": rows(f"SELECT date, video_id, video_title, sentiment, count, run_id FROM {ds}.tvums_sentiment_daily`"),
        "batch": (rows(f"SELECT * FROM {ds}.tvums_batch_snapshot` LIMIT 1") or [None])[0],
        "audit": rows(f"SELECT * FROM {ds}.tvums_run_audit` ORDER BY verified_at DESC LIMIT 14"),
    }, default=_json_default))


def _load_sample() -> dict:
    return json.loads((HERE / os.environ.get("SAMPLE_FILE", "sample_data.json")).read_text("utf-8"))


def load_data(force: bool = False) -> dict:
    with _lock:
        if force or _cache["data"] is None or time.time() - _cache["at"] > CACHE_TTL:
            _cache["data"] = _load_sample() if BACKEND == "sample" else _load_bigquery()
            _cache["at"] = time.time()
        return _cache["data"]


# -------------------------------------------------------------- aggregation
def summarize(data: dict, video: str | None, start: str | None, end: str | None) -> dict:
    all_rows = data.get("daily") or []
    titles = {}
    for r in all_rows:
        titles.setdefault(r["video_id"], r.get("video_title") or r["video_id"])

    rows = [r for r in all_rows
            if (not video or r["video_id"] == video)
            and (not start or r["date"] >= start)
            and (not end or r["date"] <= end)]

    totals = defaultdict(int)
    monthly = defaultdict(lambda: defaultdict(int))
    per_video = defaultdict(lambda: defaultdict(int))
    for r in rows:
        c = int(r["count"])
        totals[r["sentiment"]] += c
        monthly[r["date"][:7]][r["sentiment"]] += c
        per_video[r["video_id"]][r["sentiment"]] += c

    n = sum(totals.values())
    pct = {s: (totals[s] / n if n else 0.0) for s in SENTIMENTS}

    videos = []
    for vid, cnt in per_video.items():
        total = sum(cnt.values())
        videos.append({"video_id": vid, "title": titles.get(vid, vid),
                       "url": f"https://www.youtube.com/watch?v={vid}", "total": total,
                       **{s: cnt.get(s, 0) for s in SENTIMENTS}})
    # Urut jumlah komentar terambil; pemecah seri = komentar negatif (seperti panel Grafana lab)
    videos.sort(key=lambda v: (-v["total"], -v["negatif"], v["video_id"]))

    months = sorted(monthly)
    insights = [
        {"fokus": "Netral", "temuan": f"{totals['netral']}/{n} ({pct['netral']*100:.1f}%)" if n else "-",
         "langkah": "Netral sering berarti tidak ada kata kamus; baca sampel sebelum menyimpulkan."},
        {"fokus": "Negatif", "temuan": f"{totals['negatif']} komentar",
         "langkah": "Tinjau video dan konteks komentar negatif secara manual."},
        {"fokus": "Cakupan", "temuan": f"{n} komentar, {len(per_video)} video",
         "langkah": "Sampel publik tingkat atas, bukan opini seluruh penonton."},
    ]
    return {
        "filters": {"video": video, "start": start, "end": end},
        "kpi": {"komentar": n, "video": len(per_video), **{f"pct_{s}": pct[s] for s in SENTIMENTS},
                **{f"n_{s}": totals[s] for s in SENTIMENTS}},
        "trend": [{"month": m, **{s: monthly[m].get(s, 0) for s in SENTIMENTS}} for m in months],
        "top_videos": videos[:10],
        "negative_videos": [v for v in videos if v["negatif"] > 0],
        "video_options": sorted(({"video_id": k, "title": v} for k, v in titles.items()),
                                key=lambda o: o["title"].lower()),
        "date_bounds": {"min": min((r["date"] for r in all_rows), default=None),
                        "max": max((r["date"] for r in all_rows), default=None)},
        "insights": insights,
        "batch": data.get("batch"),
        "audit": data.get("audit") or [],
    }


# ------------------------------------------------------------------- routes
@app.get("/")
def index():
    return send_from_directory(HERE / "static", "index.html")


@app.get("/health")
def healthz():
    return {"status": "ok", "backend": BACKEND}


@app.get("/api/summary")
def api_summary():
    data = load_data(force=request.args.get("refresh") == "1")
    a = request.args
    return jsonify(summarize(data, a.get("video") or None, a.get("start") or None, a.get("end") or None))


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8080")), debug=False)
