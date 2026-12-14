import gzip
import json
import os
import re
import sqlite3
import threading
import time
from collections import Counter
from typing import Callable, Dict, List, Optional, Tuple

from dapytains.app.database import db
from sqlalchemy import select

from . import config, indexer, tasks, texts
from .models import Corpus, Text

LIVE_WORDS = int(os.getenv("STATS_LIVE_WORDS", "3000000"))
REFRESH = int(os.getenv("STATS_REFRESH_SECONDS", "600"))
COUNT_LIVE_CHUNKS = int(os.getenv("CONCORDANCE_COUNT_LIVE_CHUNKS", "400"))
CENSUS_LIVE = 40
CENSUS_CHECK = 60
WORD = re.compile(r"\w")
DIGITS = "0123456789"
LOCKS: Dict[str, threading.Lock] = {}
GUARD = threading.Lock()


def lock_for(name: str) -> threading.Lock:
    with GUARD:
        if len(LOCKS) > 2000:
            LOCKS.clear()
        return LOCKS.setdefault(name, threading.Lock())


def scope_size(scope: str) -> int:
    found = indexer.client().search(index=config.CHUNKS_INDEX, body={
        "size": 0, "query": {"bool": {"filter": texts.scope_filter(scope)}}, "aggs": {"words": {"sum": {"field": "words"}}}})
    return int(found["aggregations"]["words"]["value"] or 0)


def tally(scope: str) -> dict:
    raw, pairs = Counter(), Counter()
    chunks = tagged = 0
    seen = set()
    body = {"query": {"bool": {"filter": texts.scope_filter(scope)}},
            "_source": ["text_urn", "lang", "passages.text", "annotations.form", "annotations.lemma"]}
    for hit in texts.scroll(indexer.client(), body, page=200):
        source = hit["_source"]
        chunks += 1
        seen.add(source.get("text_urn"))
        for leaf in source.get("passages") or []:
            raw.update(texts.TOKEN.findall(leaf.get("text") or ""))
        notes = [item for item in source.get("annotations") or [] if WORD.search(item.get("form") or "")]
        if notes:
            tagged += 1
            lat = texts.latin(source.get("lang"))
            pairs.update((item.get("lemma") or item["form"], item["form"], lat) for item in notes)
    forms, spelled = Counter(), {}
    for word, n in raw.items():
        name = texts.norm(word)
        forms[name] += n
        if n > spelled.get(name, (0, ""))[0]:
            spelled[name] = (n, word)
    lemmas, named, lemma_forms, keys = Counter(), {}, {}, {}
    for (lemma, form, lat), n in pairs.items():
        key = keys.get((lemma, lat))
        if key is None:
            key = keys[(lemma, lat)] = texts.lemma_key(lemma, lat)
        lemmas[key] += n
        named.setdefault(key, Counter())[lemma] += n
        lemma_forms.setdefault(key, Counter())[form] += n
    return {"forms": forms, "spelled": spelled, "lemmas": lemmas, "named": named, "lemma_forms": lemma_forms,
            "chunks": chunks, "tagged": tagged, "texts": len(seen)}


def save(name: str, scope: str, generation: str, data: dict) -> dict:
    forms, spelled, lemmas, named, lemma_forms = (data[key] for key in ("forms", "spelled", "lemmas", "named", "lemma_forms"))
    os.makedirs(tasks.folder(), exist_ok=True)
    temporary = tasks.path(name, f"{os.getpid()}.{threading.get_ident()}.db.tmp")
    con = sqlite3.connect(temporary)
    try:
        con.execute("PRAGMA journal_mode=OFF")
        con.execute("PRAGMA synchronous=OFF")
        con.execute("CREATE TABLE forms (name TEXT PRIMARY KEY, n INTEGER NOT NULL, item TEXT NOT NULL)")
        con.execute("CREATE TABLE lemmas (name TEXT PRIMARY KEY, base TEXT NOT NULL, n INTEGER NOT NULL, item TEXT NOT NULL, forms TEXT NOT NULL)")
        con.executemany("INSERT INTO forms VALUES (?, ?, ?)", ((key, n, spelled[key][1]) for key, n in forms.items()))
        con.executemany("INSERT INTO lemmas VALUES (?, ?, ?, ?, ?)", (
            (key, key.rstrip(DIGITS), n, named[key].most_common(1)[0][0], json.dumps(lemma_forms[key].most_common(12), ensure_ascii=False))
            for key, n in lemmas.items()))
        con.execute("CREATE INDEX forms_n ON forms (n)")
        con.execute("CREATE INDEX lemmas_n ON lemmas (n)")
        con.execute("CREATE INDEX lemmas_base ON lemmas (base)")
        con.commit()
    finally:
        con.close()
    os.replace(temporary, tasks.path(name, "db"))
    summary = {
        "name": name, "scope": scope, "generation": generation, "created": time.time(),
        "tokens": sum(forms.values()), "forms": len(forms), "lemmas": len(lemmas),
        "chunks": data["chunks"], "texts": data["texts"], "tagged": data["tagged"],
        "lemmaTop": [{"item": named[key].most_common(1)[0][0], "n": n,
                      "forms": [{"item": form, "n": count} for form, count in lemma_forms[key].most_common(6)]}
                     for key, n in lemmas.most_common(texts.TOP)],
        "tokenTop": [{"item": spelled[key][1], "n": n} for key, n in forms.most_common(texts.TOP)],
    }
    tasks.write(name, summary)
    return summary


def compute(name: str, scope: str, generation: str) -> dict:
    return save(name, scope, generation, tally(scope))


def stats_name(scope: str) -> str:
    return tasks.named("stats", config.CHUNKS_INDEX, scope)


def stats(scope: str) -> dict:
    name, generation = stats_name(scope), texts.generation()
    found = tasks.read(name)
    if found and found.get("failed") and found.get("generation") != generation:
        found = None
    if found and found.get("generation") == generation:
        return found
    words = scope_size(scope)
    if words <= LIVE_WORDS:
        with lock_for(name):
            found = tasks.read(name)
            if found and found.get("generation") == generation and not found.get("failed"):
                return found
            return compute(name, scope, generation)
    if not found or time.time() - (found.get("created") or 0) > REFRESH:
        tasks.start(name, "stats", scope)
    if found and not found.get("failed"):
        return {**found, "stale": True}
    return {"pending": True, "scope": scope, "words": words}


def connect(name: str) -> sqlite3.Connection:
    return sqlite3.connect(f"file:{tasks.path(name, 'db')}?mode=ro", uri=True)


def lemma_keys(con: sqlite3.Connection, q: str) -> List[str]:
    wanted = texts.norm(q)
    if con.execute("SELECT 1 FROM lemmas WHERE name = ?", (wanted,)).fetchone():
        return [wanted]
    folded = texts.lemma_key(q, True)
    if folded[-1:].isdigit():
        return [folded] if con.execute("SELECT 1 FROM lemmas WHERE name = ?", (folded,)).fetchone() else []
    return [row[0] for row in con.execute("SELECT name FROM lemmas WHERE base = ? ORDER BY n DESC, rowid", (folded,))]


def stop_keys(words) -> set:
    out = set()
    for word in words:
        out.add(texts.norm(word))
        out.add(texts.lemma_key(word, True))
    return out


def unstopped(found: dict, stop: set, size: int) -> dict:
    lemma_top, token_top, dropped = [], [], {"lemmas": 0, "tokens": 0}
    try:
        con = connect(found["name"])
        try:
            for key, base, n, item, forms in con.execute("SELECT name, base, n, item, forms FROM lemmas ORDER BY n DESC"):
                if len(lemma_top) >= size:
                    break
                if key in stop or base in stop:
                    dropped["lemmas"] += 1
                    continue
                lemma_top.append({"item": item, "n": n, "forms": [{"item": form, "n": count} for form, count in json.loads(forms)[:6]]})
            for key, n, item in con.execute("SELECT name, n, item FROM forms ORDER BY n DESC"):
                if len(token_top) >= size:
                    break
                if key in stop:
                    dropped["tokens"] += 1
                    continue
                token_top.append({"item": item, "n": n})
        finally:
            con.close()
    except sqlite3.Error:
        lemma_top = [item for item in found["lemmaTop"] if texts.lemma_key(item["item"], True) not in stop and texts.norm(item["item"]) not in stop]
        token_top = [item for item in found["tokenTop"] if texts.norm(item["item"]) not in stop]
        dropped = {"lemmas": len(found["lemmaTop"]) - len(lemma_top), "tokens": len(found["tokenTop"]) - len(token_top)}
    return {"lemmaTop": lemma_top, "tokenTop": token_top, "stopped": dropped}


def lookup(name: str, mode: str, q: str, tokens: int) -> dict:
    lemma = mode == "lemma"
    table = "lemmas" if lemma else "forms"
    con = connect(name)
    try:
        if lemma:
            keys = lemma_keys(con, q)
        else:
            keys = [texts.norm(q)] if con.execute("SELECT 1 FROM forms WHERE name = ?", (texts.norm(q),)).fetchone() else []
        if not keys:
            return {"found": False, "tokens": tokens, "mode": mode}
        rows = [con.execute(f"SELECT n, item{', forms' if lemma else ''} FROM {table} WHERE name = ?", (key,)).fetchone() for key in keys]
        n = sum(row[0] for row in rows)
        rank = 1 + con.execute(f"SELECT count(*) FROM {table} WHERE n > ?", (n,)).fetchone()[0]
    finally:
        con.close()
    forms = Counter()
    for row in rows if lemma else []:
        for form, count in json.loads(row[2]):
            forms[form] += count
    return {"found": True, "tokens": tokens, "mode": mode, "item": rows[0][1], "n": n, "rank": rank, "per10k": n / tokens * 10000 if tokens else 0,
            "forms": [{"item": form, "n": count} for form, count in forms.most_common(6)]}


def counter(tests: List[Callable], lemma: bool) -> Callable[[dict], int]:
    seen: Dict = {}
    single = len(tests) == 1
    test = tests[0]

    if single and not lemma:
        def count(source: dict) -> int:
            total = 0
            for leaf in source.get("passages") or []:
                for word in texts.TOKEN.findall(leaf.get("text") or ""):
                    found = seen.get(word)
                    if found is None:
                        found = seen[word] = test({"n": texts.norm(word)})
                    total += found
            return total
        return count

    if single:
        def count(source: dict) -> int:
            lat, total = texts.latin(source.get("lang")), 0
            for item in source.get("annotations") or []:
                if not WORD.search(item.get("form") or ""):
                    continue
                key = (item.get("lemma") or "", lat)
                found = seen.get(key)
                if found is None:
                    found = seen[key] = test({"l": texts.lemma_key(key[0], lat), "lat": lat})
                total += found
            return total
        return count

    def count(source: dict) -> int:
        stream = texts.chunk_stream(source, lemma)
        return sum(1 for at in range(0, len(stream) - len(tests) + 1) if all(check(stream[at + step]) for step, check in enumerate(tests)))
    return count


def count_matches(es, body: dict, tests: List[Callable], lemma: bool) -> Tuple[int, int, int]:
    fields = ["text_urn", "lang"] + (["annotations.form", "annotations.lemma"] if lemma else ["passages.text"])
    count = counter(tests, lemma)
    total, chunks, seen = 0, 0, set()
    for hit in texts.scroll(es, {"query": body["query"], "_source": fields}, page=500):
        chunks += 1
        found = count(hit["_source"])
        if found:
            total += found
            seen.add(hit["_source"].get("text_urn"))
    return total, len(seen), chunks


def census_rows() -> List[tuple]:
    return db.session.execute(select(Text.identifier, Text.derived, Text.corpus_id).where(Text.state.isnot(None))).all()


def count_file(path: str) -> Tuple[Optional[int], str]:
    total, title = 0, ""
    try:
        with gzip.open(path, "rt", encoding="utf-8") as handle:
            for line in handle:
                document = json.loads(line)
                title = title or " ".join(str((document.get("edition") or {}).get("title") or "").split())
                for leaf in document.get("passages") or []:
                    total += len(texts.TOKEN.findall(leaf.get("text") or ""))
    except (OSError, ValueError, EOFError):
        return None, title
    return total, title


def update_census(rows: Optional[List[tuple]] = None) -> int:
    from .pipeline import docs_path

    rows = census_rows() if rows is None else rows
    known = (tasks.read("census") or {}).get("texts") or {}
    corpora = {corpus.id: corpus for corpus in Corpus.query.all()}
    out, done = {}, 0
    for identifier, derived, corpus_id in rows:
        item = known.get(identifier)
        if item and item[0] == derived and len(item) > 2:
            out[identifier] = item
            continue
        corpus = corpora.get(corpus_id)
        total, title = count_file(docs_path(corpus, identifier)) if corpus is not None and derived else (0, "")
        out[identifier] = [derived, total or 0, title]
        done += 1
        if done % 500 == 0:
            tasks.write("census", {"texts": {**known, **out}, "updated": time.time()})
    tasks.write("census", {"texts": out, "updated": time.time()})
    return done


CENSUS = {"mtime": None, "texts": {}, "titles": {}, "stamps": {}, "checked": 0.0, "started": 0.0}


def census() -> Dict[str, int]:
    try:
        mtime = os.stat(tasks.path("census", "json")).st_mtime
    except OSError:
        mtime = None
    if mtime != CENSUS["mtime"]:
        found = (tasks.read("census") or {}).get("texts") or {}
        CENSUS.update(mtime=mtime, texts={urn: item[1] for urn, item in found.items()},
                      titles={urn: item[2] for urn, item in found.items() if len(item) > 2 and item[2]},
                      stamps={urn: item[0] if len(item) > 2 else None for urn, item in found.items()})
    now = time.monotonic()
    if now - CENSUS["checked"] > CENSUS_CHECK:
        CENSUS["checked"] = now
        rows = census_rows()
        live = {row[0] for row in rows}
        missing = [row for row in rows if CENSUS["stamps"].get(row[0], "?") != row[1]]
        if missing or len(live) != len(CENSUS["stamps"]):
            if len(missing) <= CENSUS_LIVE:
                update_census(rows)
                CENSUS["mtime"] = None
                return census()
            if now - CENSUS["started"] > 600 or not CENSUS["started"]:
                CENSUS["started"] = now
                tasks.start("census", "census")
    return CENSUS["texts"]


def titles() -> Dict[str, str]:
    census()
    return CENSUS["titles"]


def tokens_of(urns, found: Dict[str, int]) -> Optional[int]:
    total = 0
    for urn in urns:
        n = found.get(urn)
        if n is None:
            return None
        total += n
    return total
