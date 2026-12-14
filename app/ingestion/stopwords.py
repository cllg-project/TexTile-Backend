import os
from datetime import datetime, timezone
from typing import Dict, Iterable, List, Optional, Set

from dapytains.app.database import db

from . import changes, config
from .models import SiteEntry

KEY = "stopwords"
FOLDER = os.path.join(config.ASSETS, "stopwords")
ALIASES = {"la": "lat", "fr": "fra", "fre": "fra", "en": "eng", "it": "ita", "es": "spa", "de": "deu", "ger": "deu", "el": "grc"}
MAX_WORDS = 3000


def known_code(lang: str) -> str:
    lang = (lang or "").split("-")[0].lower()
    return ALIASES.get(lang, lang)


def known(lang: str) -> List[str]:
    path = os.path.join(FOLDER, known_code(lang) + ".txt")
    try:
        with open(path, encoding="utf-8") as handle:
            words = handle.read().split()
    except OSError:
        return []
    return list(dict.fromkeys(words))


def stored() -> dict:
    row = db.session.get(SiteEntry, KEY)
    value = row.value if row is not None and isinstance(row.value, dict) else {}
    return {"draft": value.get("draft") or {}, "applied": value.get("applied") or {}, "changed": value.get("changed"),
            "applied_at": value.get("applied_at"), "version": value.get("version") or 0}


def keep(value: dict) -> None:
    row = db.session.get(SiteEntry, KEY) or SiteEntry(key=KEY)
    row.value, row.user = value, changes.actor()[1]
    db.session.add(row)
    db.session.commit()


def active(words: Dict[str, bool]) -> List[str]:
    return sorted(word for word, on in (words or {}).items() if on)


def clean_words(value) -> Dict[str, bool]:
    if not isinstance(value, dict):
        raise ValueError("the words must be an object of word and true or false")
    out = {}
    for word, on in value.items():
        word = " ".join(str(word).split())[:80]
        if word:
            out[word] = bool(on)
    if len(out) > MAX_WORDS:
        raise ValueError(f"at most {MAX_WORDS} words per language")
    return out


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def pending(found: dict) -> List[str]:
    langs = set(found["draft"]) | set(found["applied"])
    return sorted(lang for lang in langs if active(found["draft"].get(lang)) != sorted(found["applied"].get(lang) or []))


def listing(langs: Iterable[str]) -> dict:
    found = stored()
    codes = list(dict.fromkeys([lang for lang in langs if lang] + sorted(found["draft"]) + sorted(found["applied"])))
    out = []
    for lang in codes:
        words = found["draft"].get(lang) or {}
        out.append({"lang": lang, "known": known(lang), "words": words, "applied": sorted(found["applied"].get(lang) or []),
                    "active": len(active(words))})
    return {"langs": out, "pending": pending(found), "changed": found["changed"], "applied_at": found["applied_at"],
            "version": found["version"]}


def save(lang: str, words) -> None:
    lang = " ".join(str(lang or "").split())[:20]
    if not lang:
        raise ValueError("a language code is needed")
    found = stored()
    found["draft"][lang] = clean_words(words)
    found["changed"] = now()
    keep(found)


def apply() -> dict:
    found = stored()
    found["applied"] = {lang: active(words) for lang, words in found["draft"].items() if active(words)}
    found["applied_at"] = now()
    found["version"] = int(found["version"]) + 1
    keep(found)
    return found


def discard() -> None:
    found = stored()
    draft = {}
    for lang, words in found["applied"].items():
        old = found["draft"].get(lang) or {}
        draft[lang] = {**{word: False for word in old}, **{word: True for word in words}}
    for lang, old in found["draft"].items():
        if lang not in draft:
            draft[lang] = {word: False for word in old}
    found["draft"] = draft
    found["changed"] = now()
    keep(found)


def applied_for(langs: Optional[Iterable[str]]) -> Set[str]:
    found = stored()["applied"]
    picked = found.keys() if langs is None else [lang for lang in langs if lang in found]
    return {word for lang in picked for word in found.get(lang) or []}
