"""Sumber komentar publik YouTube.

youtube_api  Jalur resmi YouTube Data API v3 (disarankan; butuh API key, kuota
             ~1 unit per panggilan, cukup untuk 80 video/hari).
ytdlp        Mengambil halaman publik tanpa API key, sama seperti lab. Dari IP
             cloud, YouTube kadang meminta verifikasi bot; bila itu terjadi,
             gunakan youtube_api.

Kedua sumber mengembalikan (per_video, rows, errors). Nama/akun penulis TIDAK
disimpan (minimalisasi data, lihat Materi 08 slide 39).
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

import requests

log = logging.getLogger("tvums-ingest")
API = "https://www.googleapis.com/youtube/v3"
WIB = timezone(timedelta(hours=7))  # Indonesia tidak memakai DST


def _row(comment_id, video_id, title, published: datetime, text, likes) -> dict:
    published = published.astimezone(timezone.utc)
    return {
        "comment_id": comment_id,
        "video_id": video_id,
        "video_title": title,
        "published_at": published.strftime("%Y-%m-%dT%H:%M:%SZ"),
        # Tanggal komentar dalam WIB: dipakai untuk agregasi harian di dashboard.
        "comment_date": published.astimezone(WIB).strftime("%Y-%m-%d"),
        "text": text or "",
        "like_count": int(likes or 0),
    }


# ---------------------------------------------------------------- YouTube API
def _get(path: str, params: dict, api_key: str) -> dict:
    r = requests.get(f"{API}/{path}", params={**params, "key": api_key}, timeout=30)
    if r.status_code != 200:
        try:
            reason = r.json()["error"]["errors"][0]["reason"]
        except Exception:  # noqa: BLE001
            reason = f"http_{r.status_code}"
        raise ApiError(reason)
    return r.json()


class ApiError(Exception):
    pass


def _api_videos(handle: str, max_videos: int, key: str) -> list[tuple[str, str]]:
    ch = _get("channels", {"part": "contentDetails", "forHandle": handle}, key)
    if not ch.get("items"):
        raise ApiError(f"channel_not_found:{handle}")
    uploads = ch["items"][0]["contentDetails"]["relatedPlaylists"]["uploads"]
    videos, token = [], None
    while len(videos) < max_videos:
        page = _get("playlistItems", {"part": "snippet", "playlistId": uploads,
                                      "maxResults": 50, "pageToken": token or ""}, key)
        for it in page.get("items", []):
            sn = it["snippet"]
            videos.append((sn["resourceId"]["videoId"], sn.get("title", "")))
        token = page.get("nextPageToken")
        if not token:
            break
    return videos[:max_videos]


def _api_comments(video_id: str, title: str, limit: int, order: str, key: str) -> list[dict]:
    rows, token = [], None
    while len(rows) < limit:
        page = _get("commentThreads", {
            "part": "snippet", "videoId": video_id, "maxResults": min(100, limit),
            "order": order, "textFormat": "plainText", "pageToken": token or ""}, key)
        for it in page.get("items", []):
            top = it["snippet"]["topLevelComment"]
            sn = top["snippet"]
            published = datetime.fromisoformat(sn["publishedAt"].replace("Z", "+00:00"))
            rows.append(_row(top["id"], video_id, title, published,
                             sn.get("textOriginal") or sn.get("textDisplay"), sn.get("likeCount")))
        token = page.get("nextPageToken")
        if not token:
            break
    return rows[:limit]


def fetch_youtube_api(cfg: dict, api_key: str | None):
    if not api_key:
        raise SystemExit("SOURCE=youtube_api membutuhkan YOUTUBE_API_KEY (Secret Manager)")
    per_video, rows, errors = [], [], []
    for vid, title in _api_videos(cfg["channel"], cfg["max_videos"], api_key):
        entry = {"video_id": vid, "title": title, "comments": 0, "error": None}
        try:
            got = _api_comments(vid, title, cfg["max_comments_per_video"], cfg["order"], api_key)
            entry["comments"] = len(got)
            rows.extend(got)
        except ApiError as exc:
            reason = str(exc)
            if reason == "commentsDisabled":
                entry["note"] = "commentsDisabled"  # video diperiksa; komentar dimatikan
            else:
                entry["error"] = reason
                errors.append(f"{vid}: {reason}")
        per_video.append(entry)
    return per_video, rows, errors


# ---------------------------------------------------------------------- yt-dlp
def fetch_ytdlp(cfg: dict):
    import yt_dlp

    handle = cfg["channel"]
    with yt_dlp.YoutubeDL({"extract_flat": True, "playlistend": cfg["max_videos"],
                           "quiet": True, "skip_download": True}) as ydl:
        listing = ydl.extract_info(f"https://www.youtube.com/{handle}/videos", download=False)
    entries = [e for e in (listing.get("entries") or []) if e and e.get("id")][: cfg["max_videos"]]

    n = str(cfg["max_comments_per_video"])
    opts = {"quiet": True, "skip_download": True, "getcomments": True,
            "extractor_args": {"youtube": {"max_comments": [n, n, "0", "0"],
                                           "comment_sort": ["top"]}}}
    per_video, rows, errors = [], [], []
    with yt_dlp.YoutubeDL(opts) as ydl:
        for e in entries:
            vid = e["id"]
            entry = {"video_id": vid, "title": e.get("title", ""), "comments": 0, "error": None}
            try:
                info = ydl.extract_info(f"https://www.youtube.com/watch?v={vid}", download=False)
                entry["title"] = info.get("title") or entry["title"]
                got = []
                for c in info.get("comments") or []:
                    if c.get("parent", "root") != "root":
                        continue  # hanya komentar tingkat atas, tanpa balasan
                    ts = datetime.fromtimestamp(int(c.get("timestamp") or 0), tz=timezone.utc)
                    got.append(_row(c["id"], vid, entry["title"], ts, c.get("text"), c.get("like_count")))
                got = got[: cfg["max_comments_per_video"]]
                entry["comments"] = len(got)
                rows.extend(got)
            except Exception as exc:  # noqa: BLE001
                entry["error"] = type(exc).__name__
                errors.append(f"{vid}: {str(exc)[:200]}")
            per_video.append(entry)
    return per_video, rows, errors


def fetch_comments(cfg: dict, api_key: str | None = None):
    if cfg["source"] == "youtube_api":
        return fetch_youtube_api(cfg, api_key)
    if cfg["source"] == "ytdlp":
        return fetch_ytdlp(cfg)
    raise SystemExit(f"SOURCE tidak dikenal: {cfg['source']}")
