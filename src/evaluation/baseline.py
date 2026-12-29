"""
src.evaluation.baseline
The simple alternative the AI news review has to beat: a keyword search with one word list per kind of trouble.
It reads the same headline and summary and gets the same stock tags. Written and tuned only on articles published
before the test window, then frozen (hash pinned in tests/test_flag_test.py).
"""

from __future__ import annotations

import hashlib
import json
import re

BASELINE_NAME = "keywords_v1"

KEYWORDS = {
    "legal": [r"\bfraud", r"\bscam\b", r"\bprob(?:e|es|ing)\b", r"\binvestigat", r"\braid(?:s|ed)?\b", r"\bsearch operation",
              r"\bmoney.launder", r"\bpmla\b", r"\bfemas?\b", r"\benforcement directorate\b", r"\bcbi\b", r"\bfir\b",
              r"\bcharge ?sheet", r"\barrest(?:s|ed) ", r"\bshow.cause\b", r"\bpenalt(?:y|ies)\b", r"\binsider trading\b",
              r"\bdebarred\b", r"\bbarred\b", r"\blawsuit", r"\bsued\b", r"\bbribe", r"\bmisconduct\b", r"\bantitrust\b"],
    "accounts": [r"\bauditors? (?:resign|quit|step)", r"\bresign\w* (?:as|of) (?:statutory )?auditor", r"\bqualified opinion\b",
                 r"\badverse opinion\b", r"\brestate(?:d|ment|s)\b.{0,40}\b(?:account|financial|result)",
                 r"\baccounting (?:irregularit|lapse|discrepanc|fraud)", r"\bforensic audit\b"],
    "default": [r"\bdefault(?:s|ed)?\b", r"\binsolvency\b", r"\bbankruptcy\b", r"\bnclt\b", r"\bmissed (?:debt |interest |loan )?payment",
                r"\b(?:credit )?rating (?:cut|downgrad)", r"\bdowngrad\w+ .{0,40}\bcredit rating\b", r"\boutlook to negative\b"],
    "leadership": [r"\b(?:ceo|cfo|md|managing director|chair(?:man|person)?|chief executive|chief financial officer)\b.{0,60}"
                   r"\b(?:resign|quit|step(?:s|ped)? down|sacked|ousted|removed|exits?)",
                   r"\b(?:resign|quit|step(?:s|ped)? down|sacked|ousted|removed|exits?)\w*\b.{0,60}"
                   r"\b(?:ceo|cfo|md|managing director|chair(?:man|person)?|chief executive|chief financial officer)\b",
                   r"\bcalls it quits\b", r"\bboardroom (?:battle|fight|tussle)"],
    "shock": [r"\bshut ?down\b", r"\bshuts\b", r"\bfire (?:at|in|breaks)\b", r"\bblast\b", r"\bexplosion\b", r"\baccident\b",
              r"\bcyber ?-?attack", r"\bransomware\b", r"\bdata breach\b", r"\b(?:product|drug|vehicle|voluntary) recall", r"\brecall(?:s|ed|ing) (?:over |nearly |about )?[\d,]+", r"\bform 483\b",
              r"\bwarning letter\b", r"\bimport alert\b", r"\blicen[cs]e (?:cancel|revok|suspend)", r"\bcontract (?:cancel|terminat)",
              r"\bterminat\w+ .{0,30}\b(?:contract|agreement|order)\b", r"\bstrike\b",
              r"\boutage\b", r"\bdisruption", r"\bflights? cancel", r"\baction letter\b", r"\bcomplete response letter\b",
              r"\bsetback\b", r"\bclosure of\b"],
}
_PATTERNS = {kind: re.compile("|".join(words), re.IGNORECASE) for kind, words in KEYWORDS.items()}


def baseline_hash() -> str:
    return hashlib.sha256(json.dumps(KEYWORDS, sort_keys=True).encode()).hexdigest()[:16]


def keyword_flags(title: str, summary: str) -> list[str]:
    """The kinds of trouble whose words appear in the headline or summary."""
    text = f"{title}\n{summary}"
    return [kind for kind, pattern in _PATTERNS.items() if pattern.search(text)]
