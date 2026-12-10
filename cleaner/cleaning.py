"""Aturan pembersihan per event (padanan flink/clean_comments.sql di lab).

* pangkas & rapikan spasi pada teks dan judul
* buang kolom yang tidak dipakai analisis (like_count, fetched_at, source, ...)
* tolak record yang kolom wajibnya kosong atau tanggalnya tidak valid
"""
from __future__ import annotations

import re
from datetime import datetime, timezone

REQUIRED = ("run_id", "comment_id", "video_id", "comment_date", "text")
_WS = re.compile(r"\s+")
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _squash(value) -> str:
    return _WS.sub(" ", str(value or "")).strip()


def clean_record(rec: dict) -> tuple[bool, dict]:
    """Kembalikan (True, record_bersih) atau (False, record_penolakan)."""
    out = {
        "run_id": _squash(rec.get("run_id")),
        "comment_id": _squash(rec.get("comment_id")),
        "video_id": _squash(rec.get("video_id")),
        "video_title": _squash(rec.get("video_title")),
        "published_at": _squash(rec.get("published_at")),
        "comment_date": _squash(rec.get("comment_date")),
        "text": _squash(rec.get("text")),
        "cleaned_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    missing = [k for k in REQUIRED if not out[k]]
    if missing:
        return False, _reject(out, "kolom_wajib_kosong:" + ",".join(missing))
    if not _DATE.match(out["comment_date"]):
        return False, _reject(out, "comment_date_tidak_valid")
    return True, out


def _reject(out: dict, reason: str) -> dict:
    # Teks komentar tidak ikut disimpan di tabel penolakan (minimalisasi data).
    return {"run_id": out["run_id"], "comment_id": out["comment_id"],
            "video_id": out["video_id"], "reason": reason, "cleaned_at": out["cleaned_at"]}
