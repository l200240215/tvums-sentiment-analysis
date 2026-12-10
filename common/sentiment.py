"""Klasifikasi sentimen berbasis kamus (implementasi acuan).

Logika ini SAMA dengan stored procedure BigQuery `sp_build_gold`
(bigquery/30_procedures.sql) dan dipakai untuk uji unit serta run lokal:

  * teks -> huruf kecil -> token = deret huruf/angka (regex [^\\W_]+)
  * kata positif = +1, kata negatif = -1, kata lain = 0
  * bila ada kata negasi pada 1 atau 2 token sebelumnya, polaritas dibalik
  * skor > 0 positif, skor < 0 negatif, skor = 0 netral
"""
from __future__ import annotations

import csv
import re
from dataclasses import dataclass, field
from pathlib import Path

TOKEN_RE = re.compile(r"[^\W_]+", re.UNICODE)
NEGATION_WINDOW = 2
DEFAULT_LEXICON = Path(__file__).resolve().parent.parent / "bigquery" / "lexicon.csv"


@dataclass
class Lexicon:
    polarity: dict[str, int] = field(default_factory=dict)
    negations: set[str] = field(default_factory=set)

    @classmethod
    def from_csv(cls, path: str | Path = DEFAULT_LEXICON) -> "Lexicon":
        lex = cls()
        with open(path, newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                term = row["term"].strip().lower()
                if row["kind"] == "negation":
                    lex.negations.add(term)
                else:
                    lex.polarity[term] = int(row["polarity"])
        return lex


def tokenize(text: str) -> list[str]:
    return TOKEN_RE.findall((text or "").lower())


def score(text: str, lex: Lexicon) -> int:
    tokens = tokenize(text)
    total = 0
    for i, tok in enumerate(tokens):
        pol = lex.polarity.get(tok, 0)
        if not pol:
            continue
        window = tokens[max(0, i - NEGATION_WINDOW):i]
        if any(t in lex.negations for t in window):
            pol = -pol
        total += pol
    return total


def label(text: str, lex: Lexicon) -> str:
    s = score(text, lex)
    return "positif" if s > 0 else "negatif" if s < 0 else "netral"
