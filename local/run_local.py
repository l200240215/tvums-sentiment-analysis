"""Simulasi lokal seluruh pipeline (tanpa GCP) untuk uji logika & rekonsiliasi N.

  python local/run_local.py local/data/comments.jsonl local/data/source-summary.json local/out

Meniru tiap tahap cloud dengan Python murni:
  publish -> Pub/Sub (diberi duplikat at-least-once + event run lama)
  cleaner -> cleaning.clean_record          (Cloud Run tvums-cleaner)
  silver  -> filter ID bronze + dedup        (sp_build_silver)
  gold    -> label kamus + agregasi + CSV    (sp_build_gold)
  serving -> sqlite, ganti snapshot 1 transaksi (sp_publish_serving)
  verify  -> lima checkpoint N + result.json (sp_verify)
"""
import csv, json, random, sqlite3, sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "common"), str(ROOT / "cleaner")]
from cleaning import clean_record  # noqa: E402
from sentiment import Lexicon, label, score  # noqa: E402


def main(comments_path, summary_path, out_dir):
    out = Path(out_dir); out.mkdir(parents=True, exist_ok=True)
    summary = json.loads(Path(summary_path).read_text("utf-8"))
    run_id, N = summary["run_id"], summary["comments"]
    bronze = [json.loads(l) for l in Path(comments_path).read_text("utf-8").splitlines() if l.strip()]

    # Pub/Sub at-least-once: kirim ulang 10% event + sisa event dari run lama di "topik"
    rng = random.Random(1)
    stream = bronze + rng.sample(bronze, max(1, len(bronze) // 10))
    stream += [{**bronze[0], "run_id": "run-lama", "comment_id": "old-1"}]
    cleaned, rejected = [], []
    for ev in stream:
        ok, rec = clean_record(ev)
        (cleaned if ok else rejected).append(rec)

    bronze_ids = {r["comment_id"] for r in bronze if r["run_id"] == run_id}
    silver, seen = [], set()
    for r in cleaned:
        if r["run_id"] == run_id and r["comment_id"] in bronze_ids and r["comment_id"] not in seen:
            seen.add(r["comment_id"]); silver.append(r)
    print(f"Batch cocok: {len(silver)}/{N} komentar" if len(silver) == N else f"Batch TIDAK cocok: {len(silver)}/{N}")

    lex = Lexicon.from_csv()
    gold = Counter((r["comment_date"], r["video_id"], label(r["text"], lex)) for r in silver)
    csv_path = out / "sentiment_daily.csv"
    with open(csv_path, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh); w.writerow(["run_id", "date", "video_id", "sentiment", "count"])
        for (d, v, s), c in sorted(gold.items()):
            w.writerow([run_id, d, v, s, c])
    with open(csv_path, encoding="utf-8") as fh:
        csv_total = sum(int(r["count"]) for r in csv.DictReader(fh))

    titles = {v["video_id"]: v["title"] for v in summary["per_video"]}
    db = sqlite3.connect(out / "serving.db")
    db.executescript("""
      CREATE TABLE IF NOT EXISTS tvums_sentiment_daily(date TEXT, video_id TEXT, video_title TEXT, sentiment TEXT, count INT, run_id TEXT);
      CREATE TABLE IF NOT EXISTS tvums_batch_snapshot(run_id TEXT, comments INT);""")
    with db:  # satu transaksi: snapshot lama diganti seluruhnya atau tidak sama sekali
        db.execute("DELETE FROM tvums_sentiment_daily"); db.execute("DELETE FROM tvums_batch_snapshot")
        db.executemany("INSERT INTO tvums_sentiment_daily VALUES (?,?,?,?,?,?)",
                       [(d, v, titles.get(v, v), s, c, run_id) for (d, v, s), c in gold.items()])
        db.execute("INSERT INTO tvums_batch_snapshot VALUES (?,?)", (run_id, N))
    serving_total = db.execute("SELECT SUM(count) FROM tvums_sentiment_daily").fetchone()[0]
    snapshot_n = db.execute("SELECT comments FROM tvums_batch_snapshot").fetchone()[0]

    audit = {"run_id": run_id, "source_n": N, "raw_lines": len(bronze), "raw_unique_ids": len(bronze_ids),
             "cleaned_unique": len(silver), "rejected": len(rejected), "csv_total": csv_total,
             "serving_total": serving_total, "snapshot_comments": snapshot_n}
    ok = all(audit[k] == N for k in ("raw_lines", "raw_unique_ids", "cleaned_unique", "csv_total",
                                     "serving_total", "snapshot_comments"))
    audit.update(status="OK" if ok else "MISMATCH", verified_at="2026-11-24T01:07:30Z",
                 message=f"N={N} raw={len(bronze)} cleaned={len(silver)} csv={csv_total} serving={serving_total}")
    (out / "result.json").write_text(json.dumps(audit, indent=2), "utf-8")

    labels = Counter(label(r["text"], lex) for r in silver)
    print("Label:", dict(labels), "| result:", audit["status"])

    # Data contoh untuk dashboard lokal (DATA_BACKEND=sample)
    sample = {"daily": [{"date": d, "video_id": v, "video_title": titles.get(v, v), "sentiment": s,
                         "count": c, "run_id": run_id} for (d, v, s), c in sorted(gold.items())],
              "batch": {"run_id": run_id, "fetched_at": summary["fetched_at"], "source": summary["source"],
                        "channel": summary["channel"], "max_videos": summary["max_videos"],
                        "max_comments_per_video": summary["max_comments_per_video"],
                        "videos_seen": summary["videos_seen"], "videos_processed": summary["videos_processed"],
                        "videos_with_comments": summary["videos_with_comments"], "comments": N,
                        "earliest_comment_date": summary["earliest_comment_date"],
                        "latest_comment_date": summary["latest_comment_date"], "ingest_errors": len(summary["errors"]),
                        "model": "kamus v1 (belum divalidasi manual)"},
              "audit": [audit]}
    (out / "sample_data.json").write_text(json.dumps(sample, ensure_ascii=False, indent=1), "utf-8")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:4]))
