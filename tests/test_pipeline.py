import json, sys, unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for p in ("common", "cleaner", "ingest", "dashboard"):
    sys.path.insert(0, str(ROOT / p))

from sentiment import Lexicon, label, score, tokenize  # noqa: E402
from cleaning import clean_record  # noqa: E402


class TestSentiment(unittest.TestCase):
    lex = Lexicon.from_csv()

    def test_contoh_slide_20(self):
        # tidak(negasi) bagus(+1 -> -1) tapi informatif(+1) = 0 -> netral
        self.assertEqual(score("Videonya tidak bagus tapi informatif", self.lex), 0)
        self.assertEqual(label("Videonya tidak bagus tapi informatif", self.lex), "netral")

    def test_positif_negatif(self):
        self.assertEqual(label("Mantap, sangat bermanfaat!", self.lex), "positif")
        self.assertEqual(label("kecewa sekali", self.lex), "negatif")
        self.assertEqual(label("hadir dari Sukoharjo", self.lex), "netral")

    def test_jendela_negasi_dua_kata(self):
        self.assertEqual(score("tidak terlalu bagus", self.lex), -1)      # 2 kata sebelumnya: dibalik
        self.assertEqual(score("tidak suka yang bagus", self.lex), 1)     # 3 kata sebelumnya: tetap
        self.assertEqual(score("gak jelek", self.lex), 1)                 # negatif dibalik jadi positif

    def test_tokenisasi_unicode(self):
        self.assertEqual(tokenize("Keren!!! 👍 mantap_jiwa"), ["keren", "mantap", "jiwa"])


class TestCleaning(unittest.TestCase):
    base = {"run_id": "r1", "comment_id": "c1", "video_id": "v1", "video_title": " Judul ",
            "published_at": "2026-10-01T01:00:00Z", "comment_date": "2026-10-01",
            "text": "  halo \n  semua ", "like_count": 3, "source": "x"}

    def test_rapikan_dan_buang_kolom(self):
        ok, out = clean_record(self.base)
        self.assertTrue(ok)
        self.assertEqual(out["text"], "halo semua")
        self.assertEqual(out["video_title"], "Judul")
        self.assertNotIn("like_count", out)

    def test_tolak_kolom_wajib_kosong(self):
        ok, out = clean_record({**self.base, "text": "   "})
        self.assertFalse(ok)
        self.assertIn("text", out["reason"])
        self.assertNotIn("text", out)  # teks tidak disimpan di tabel penolakan

    def test_tolak_tanggal(self):
        ok, out = clean_record({**self.base, "comment_date": "01/10/2026"})
        self.assertFalse(ok)


class TestIngestSummary(unittest.TestCase):
    def test_summary(self):
        from main import build_summary
        rows = [{"comment_date": "2026-10-02"}, {"comment_date": "2026-09-01"}]
        per = [{"video_id": "a", "comments": 2, "error": None},
               {"video_id": "b", "comments": 0, "error": "http_500"}]
        s = build_summary("r", {"source": "youtube_api", "channel": "@tvums", "max_videos": 80,
                                "max_comments_per_video": 50}, "t", per, rows, ["b: http_500"])
        self.assertEqual((s["comments"], s["videos_seen"], s["videos_processed"], s["videos_with_comments"]), (2, 2, 1, 1))
        self.assertEqual((s["earliest_comment_date"], s["latest_comment_date"]), ("2026-09-01", "2026-10-02"))


class TestDashboard(unittest.TestCase):
    def test_summarize(self):
        from app import summarize
        data = {"daily": [
            {"date": "2026-01-05", "video_id": "a", "video_title": "A", "sentiment": "positif", "count": 3},
            {"date": "2026-01-20", "video_id": "a", "video_title": "A", "sentiment": "negatif", "count": 1},
            {"date": "2026-02-01", "video_id": "b", "video_title": "B", "sentiment": "netral", "count": 4},
        ], "batch": None, "audit": []}
        s = summarize(data, None, None, None)
        self.assertEqual(s["kpi"]["komentar"], 8)
        self.assertEqual(s["kpi"]["video"], 2)
        self.assertEqual([v["video_id"] for v in s["top_videos"]], ["a", "b"])  # seri 4-4, pemecah = negatif
        self.assertEqual([v["video_id"] for v in s["negative_videos"]], ["a"])
        self.assertEqual(s["trend"][0], {"month": "2026-01", "positif": 3, "netral": 0, "negatif": 1})
        f = summarize(data, "b", "2026-01-15", None)
        self.assertEqual(f["kpi"]["komentar"], 4)


class TestArtifacts(unittest.TestCase):
    def test_workflow_yaml(self):
        import yaml
        wf = yaml.safe_load((ROOT / "workflows/tvums_pipeline.yaml").read_text())
        tasks = [list(s)[0] for s in wf["main"]["steps"] if list(s)[0].startswith("t")]
        self.assertEqual(len([t for t in tasks if t[1].isdigit()]), 8)

    def test_lexicon(self):
        lex = Lexicon.from_csv()
        self.assertEqual(sum(1 for v in lex.polarity.values() if v > 0), 11)
        self.assertEqual(sum(1 for v in lex.polarity.values() if v < 0), 9)

    def test_sql_placeholders(self):
        for f in (ROOT / "bigquery").glob("*.sql"):
            txt = f.read_text()
            self.assertNotIn("${", txt, f.name)
            self.assertEqual(txt.count("`") % 2, 0, f.name)


if __name__ == "__main__":
    unittest.main()
