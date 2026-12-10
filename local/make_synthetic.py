"""Buat batch sintetis (source=synthetic) untuk uji lokal. BUKAN data kanal TV UMS."""
import json, random, sys
from datetime import date, timedelta

random.seed(7)
VIDEOS = [("vid-A001", "Wisuda Periode III"), ("vid-B002", "Profil Program Studi"),
          ("vid-C003", "Liputan Riset Mahasiswa"), ("vid-D004", "Talkshow Kesehatan"),
          ("vid-E005", "Kuliah Umum Teknologi"), ("vid-F006", "Festival Seni Kampus")]
TEMPLATES = [
    "videonya bagus dan informatif", "mantap, semangat terus", "keren sekali liputannya",
    "sangat bermanfaat untuk mahasiswa baru", "bangga jadi alumni", "acaranya hebat",
    "suaranya kurang jelas", "videonya tidak bagus tapi informatif", "kecewa, siarannya lambat",
    "jelek kualitas audionya", "parah, link pendaftaran salah", "kapan jadwal berikutnya?",
    "hadir dari Sukoharjo", "terima kasih admin", "nonton dari Klaten", "lanjutkan episode dua",
    "tidak buruk untuk pemula", "gak jelek kok", "sedih nggak bisa datang", "salam dari kelas B",
]

def main(out_jsonl, out_summary, run_id="synthetic-001", n=60):
    rows, per = [], {v: 0 for v, _ in VIDEOS}
    start = date(2025, 6, 1)
    for i in range(n):
        vid, title = random.choice(VIDEOS)
        d = start + timedelta(days=random.randint(0, 520))
        rows.append({"comment_id": f"c{i:04d}", "video_id": vid, "video_title": title,
                     "published_at": f"{d}T03:00:00Z", "comment_date": str(d),
                     "text": "  " + random.choice(TEMPLATES) + "  ", "like_count": random.randint(0, 9),
                     "run_id": run_id, "fetched_at": "2026-11-24T01:00:00Z", "source": "synthetic"})
        per[vid] += 1
    with open(out_jsonl, "w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps(r, ensure_ascii=False) + "\n")
    dates = sorted(r["comment_date"] for r in rows)
    summary = {"run_id": run_id, "fetched_at": "2026-11-24T01:00:00Z", "source": "synthetic",
               "channel": "@tvums", "max_videos": 80, "max_comments_per_video": 50,
               "videos_seen": len(VIDEOS) + 2, "videos_processed": len(VIDEOS) + 2,
               "videos_with_comments": sum(1 for c in per.values() if c), "comments": len(rows),
               "earliest_comment_date": dates[0], "latest_comment_date": dates[-1],
               "per_video": [{"video_id": v, "title": t, "comments": per[v], "error": None} for v, t in VIDEOS],
               "errors": []}
    with open(out_summary, "w", encoding="utf-8") as fh:
        fh.write(json.dumps(summary, ensure_ascii=False) + "\n")

if __name__ == "__main__":
    main(*sys.argv[1:3])
