import csv
import html
import io
import os
import re
import threading
import time
import unicodedata
from collections import Counter, OrderedDict
from typing import Any, Dict, Iterable, Iterator, List, NamedTuple, Optional, Set, Tuple
from urllib.parse import quote, urlencode

from dapytains.app.database import Collection, db
from flask import Blueprint, Response, jsonify, request, stream_with_context
from lxml import etree
from sqlalchemy import func, select

from .. import limits
from ..search_routes import hierarchy
from ..search_routes.text import fold
from . import config, counts, indexer, stopwords, taggers, tasks
from .export import squeeze
from .models import Corpus, NodeSource, Text

blueprint = Blueprint("texts", __name__, url_prefix="/texts")

LETTER = r"[^\W\d_]"
MARK = "̀-ͯ҃-҉᪰-᫿᷀-᷿⃐-⃿︠-︯"
APOSTROPHES = "᾽’ʼ'᾿"
TOKEN = re.compile(rf"(?:{LETTER}|[{MARK}])(?:{LETTER}|[{MARK}]|[{APOSTROPHES}])*")
WINDOW = 10000
SOURCE = ["text_urn", "text_title", "lang", "corpus", "author.id", "author.name", "author.date", "author.date_range",
          "work.urn", "work.title", "work.date", "work.date_range", "edition.title", "edition.year",
          "chunk.start", "chunk.end", "chunk.index", "chunk.of"]
MODES = ("form", "lemma", "phrase")


def norm(value: str) -> str:
    value = unicodedata.normalize("NFD", value or "")
    value = re.sub("[̀-ͯͅ]", "", value)
    value = re.sub(f"[{APOSTROPHES}]", "'", value)
    return value.lower().replace("ς", "σ")


def latin(lang: Optional[str]) -> bool:
    return (lang or "").split("-")[0].lower() in ("la", "lat")


def lemma_key(value: str, lat: bool) -> str:
    value = norm(value)
    return value.replace("j", "i").replace("v", "u") if lat else value


def tokens(text: str, ref: str) -> List[dict]:
    return [{"t": match.group(0), "n": norm(match.group(0)), "u": ref} for match in TOKEN.finditer(text or "")]


def term_test(term: str, lemma: bool = False):
    wanted = norm(term)
    if lemma:
        folded = lemma_key(term, True)
        loose = not folded[-1:].isdigit()

        def test(token):
            found = token.get("l") or ""
            if not token.get("lat"):
                return found == wanted
            return found == folded or (loose and found.rstrip("0123456789") == folded)
        return test
    if wanted.endswith("*") and len(wanted) > 1:
        start = wanted[:-1]
        return lambda token: token["n"].startswith(start)
    if wanted.startswith("*") and len(wanted) > 1:
        end = wanted[1:]
        return lambda token: token["n"].endswith(end)
    return lambda token: token["n"] == wanted


def failed(error: Exception):
    return jsonify({"message": f"the search is not available: {type(error).__name__}"}), 503


def values(name: str) -> List[str]:
    found = []
    for item in request.args.getlist(name):
        found += [part.strip() for part in item.split(",") if part.strip()] if name != "scope" else [item.strip()]
    return [item for item in found if item]


def scope_texts(scopes: List[str]) -> Optional[set]:
    if not scopes or "all" in scopes:
        return None
    snap = hierarchy.snapshot()
    found = set()
    for value in scopes:
        kind, _, identifier = value.partition(":")
        if kind in ("work", "edition", "text"):
            found.add(identifier)
            continue
        below = hierarchy.descendants(identifier)
        if below is not None:
            found |= below[1]
        key = snap.by_identifier.get(identifier)
        if key is not None and snap.nodes[key].resource:
            found.add(identifier)
    return found


def year(name: str) -> Optional[int]:
    try:
        return int(request.args[name]) if request.args.get(name, "").strip() else None
    except ValueError:
        return None


def filters() -> List[dict]:
    out = []
    if values("lang"):
        out.append({"terms": {"lang": values("lang")}})
    if values("corpus"):
        out.append({"terms": {"corpus": values("corpus")}})
    texts = scope_texts(values("scope"))
    if texts is not None:
        out.append({"terms": {"text_urn": sorted(texts)}})
    start, end = year("from"), year("to")
    if start is not None or end is not None:
        span = {"relation": "intersects", **({"gte": start} if start is not None else {}), **({"lte": end} if end is not None else {})}
        out.append({"bool": {"minimum_should_match": 1, "should": [
            {"range": {"work.date_range": span}},
            {"bool": {"must_not": {"exists": {"field": "work.date_range"}}, "filter": {"range": {"author.date_range": span}}}},
        ]}})
    return out


def describe(source: dict, labels: Optional[Dict[str, str]] = None) -> dict:
    author, work, chunk = source.get("author") or {}, source.get("work") or {}, source.get("chunk") or {}
    labels = shape().labels if labels is None else labels
    return {
        "text": source.get("text_urn"), "title": source.get("text_title") or work.get("title") or source.get("text_urn"),
        "lang": source.get("lang") or "", "corpus": source.get("corpus"), "corpus_label": labels.get(source.get("corpus") or "", ""),
        "author": {"id": author.get("id"), "name": author.get("name") or "", "date": author.get("date"), "range": author.get("date_range")},
        "work": {"urn": work.get("urn"), "title": work.get("title") or "", "date": work.get("date"), "range": work.get("date_range")},
        "edition": (source.get("edition") or {}).get("title") or "", "year": (source.get("edition") or {}).get("year"),
        "chunk": {"start": chunk.get("start"), "end": chunk.get("end"), "index": chunk.get("index"), "of": chunk.get("of")},
    }


def works_query(q: str) -> dict:
    fields = ["text_title", "work.title", "author.name"]
    return {"bool": {"minimum_should_match": 1, "should": [
        *({"match": {field: {"query": q, "operator": "and"}}} for field in fields),
        *({"match_phrase_prefix": {field: {"query": q}}} for field in fields),
    ]}}


def passages_query(q: str, hits: int = 3) -> dict:
    return {"nested": {"path": "passages", "score_mode": "sum", "query": {"match_phrase_prefix": {"passages.text.folded": {"query": q, "max_expansions": 50}}},
                       "inner_hits": {"size": hits, "_source": False, "docvalue_fields": ["passages.ref"], "highlight": {
                           "encoder": "html", "pre_tags": ["<mark>"], "post_tags": ["</mark>"],
                           "fields": {"passages.text.folded": {"fragment_size": 220, "number_of_fragments": 1, "no_match_size": 220}}}}}}


def collection_hits(q: str, start: int = 0, limit: int = 8) -> tuple:
    found = shape()
    snap, langs = found.snap, values("lang")
    within = None
    for value in values("scope"):
        kind, _, identifier = value.partition(":")
        below = hierarchy.descendants(identifier) if kind == "collection" else None
        within = (within or set()) | (below[0] if below else set())
    keys = []
    for key, node in snap.nodes.items():
        if node.resource or node.identifier == config.ROOT_ID or not found.below.get(key):
            continue
        if langs and not any(found.langs.get(key, Counter()).get(lang) for lang in langs):
            continue
        if within is not None and node.identifier not in within:
            continue
        keys.append(key)
    words = [word for word in loose(q).split() if word]
    hits = [key for key in ranked(q, keys, found) if matches(found, key, words) == len(words)]
    parents = parents_of(snap)
    return len(hits), [aliased({"id": snap.nodes[key].identifier, "label": snap.nodes[key].title, "kind": found.kinds.get(key, "collection"),
                                "count": size_of(found, key), "path": path_of(snap, parents, key)[-2:]}, found, key, q) for key in hits[start:start + limit]]


def marked(text: str, wanted: Set[str], width: int = 240) -> str:
    spots = [match for match in TOKEN.finditer(text or "") if norm(match.group(0)) in wanted]
    if not spots:
        return html.escape(text[:width], quote=False)
    begin = max(0, spots[0].start() - width // 3)
    if begin:
        begin = text.rfind(" ", 0, begin) + 1
    end = max(min(len(text), begin + width), spots[0].end())
    if end < len(text):
        space = text.find(" ", end)
        end = space if space > 0 else len(text)
    out, last = [], begin
    for match in spots:
        if match.start() < begin or match.end() > end:
            continue
        out += [html.escape(text[last:match.start()], quote=False), "<mark>", html.escape(match.group(0), quote=False), "</mark>"]
        last = match.end()
    out.append(html.escape(text[last:end], quote=False))
    return "".join(out)


def lemma_hits(es, q: str, flt: list, start: int, size: int) -> Tuple[int, List[dict]]:
    terms = q.split()
    tests = [term_test(term, True) for term in terms]
    found = es.search(index=config.CHUNKS_INDEX, body={
        "query": {"bool": {"must": [candidates(terms, "lemma")], "filter": flt}},
        "from": start, "size": size, "track_total_hits": True, "sort": [{"text_urn": "asc"}, {"chunk.index": "asc"}],
        "_source": SOURCE + ["annotations.form", "annotations.lemma", "annotations.ref", "passages.ref", "passages.text"]})
    labels, items = shape().labels, []
    for hit in found["hits"]["hits"]:
        source = hit["_source"]
        lat, forms = latin(source.get("lang")), {}
        for item in source.get("annotations") or []:
            token = {"l": lemma_key(item.get("lemma") or "", lat), "lat": lat}
            if any(test(token) for test in tests):
                forms.setdefault(item.get("ref") or "", set()).add(norm(item.get("form") or ""))
        shown = []
        for leaf in source.get("passages") or []:
            wanted = forms.get(leaf.get("ref") or "")
            if wanted and len(shown) < 3:
                shown.append({"ref": leaf.get("ref"), "html": marked(squeeze(leaf.get("text") or "").strip(), wanted)})
        items.append({"type": "passage", **describe(source, labels), "hits": shown})
    return found["hits"]["total"]["value"], items


@blueprint.get("/search/")
def search_route():
    q = (request.args.get("q") or "").strip()
    mode = "lemma" if request.args.get("mode") == "lemma" else "form"
    kind = request.args.get("kind", "all")
    kind = "collection" if kind == "work" else kind
    page = max(1, request.args.get("page", 1, type=int))
    size = min(50, max(1, request.args.get("size", 10, type=int)))
    out = {"q": q, "mode": mode, "kind": kind, "page": page, "size": size, "total": 0, "collections": 0, "works": 0, "passages": 0, "items": []}
    if not q:
        return jsonify(out)
    offset = (page - 1) * size
    if offset + size > WINDOW:
        return jsonify({"message": "this page is too far, narrow the search"}), 400
    es, flt = indexer.client(), filters()
    try:
        if mode == "lemma":
            out["passages"], out["items"] = lemma_hits(es, q, flt, offset, size)
            out["total"] = out["passages"]
            return jsonify(out)
        works = []
        if kind != "passage":
            if kind == "collection":
                out["collections"], out["nodes"] = collection_hits(q, offset, size)
            else:
                out["collections"], nodes = collection_hits(q)
                out["nodes"] = nodes if page == 1 else []
            found = es.search(index=config.CHUNKS_INDEX, body={
                "query": {"bool": {"must": [works_query(q)], "filter": flt}}, "collapse": {"field": "text_urn"},
                "from": offset, "size": size, "_source": SOURCE, "track_total_hits": False,
                "aggs": {"texts": {"cardinality": {"field": "text_urn"}}}})
            out["works"] = found["aggregations"]["texts"]["value"]
            works = [{"type": "work", **describe(hit["_source"])} for hit in found["hits"]["hits"]]
        out["items"] = works
        if kind != "collection" and len(works) < size:
            start = max(0, offset - out["works"]) if not works else 0
            found = es.search(index=config.CHUNKS_INDEX, body={
                "query": {"bool": {"must": [passages_query(q)], "filter": flt}},
                "from": start, "size": size - len(works), "_source": SOURCE, "track_total_hits": True})
            out["passages"] = found["hits"]["total"]["value"]
            for hit in found["hits"]["hits"]:
                inner = hit.get("inner_hits", {}).get("passages", {}).get("hits", {}).get("hits", [])
                shown = [{"ref": ((item.get("fields") or {}).get("passages.ref") or [None])[0],
                          "html": " ".join((item.get("highlight") or {}).get("passages.text.folded", [""])[:1])} for item in inner]
                out["items"].append({"type": "passage", **describe(hit["_source"]), "hits": shown})
        elif kind != "collection":
            found = es.search(index=config.CHUNKS_INDEX, body={
                "query": {"bool": {"must": [passages_query(q, 0)], "filter": flt}}, "size": 0, "track_total_hits": True})
            out["passages"] = found["hits"]["total"]["value"]
    except Exception as error:
        return failed(error)
    out["total"] = out["works"] + out["passages"]
    return jsonify(out)


def spelled(key: str) -> str:
    out = key.replace("u", "[uv]").replace("i", "[ij]")
    return out if key[-1:].isdigit() else out + "[0-9]*"


def candidates(terms: List[str], mode: str) -> dict:
    if mode == "lemma":
        keys = [lemma_key(term, True) for term in terms]
        if all(re.fullmatch(r"[a-z]+[0-9]*", key) for key in keys):
            return {"bool": {"must": [{"regexp": {"tokens": {"value": "l_" + spelled(key)}}} for key in keys]}}
        return {"match_phrase": {"tokens": " ".join(f"L_{term}" for term in terms)}}
    must = []
    for term in terms:
        if "*" in term:
            cleaned = re.sub(r"[+\-=&|><!(){}\[\]^\"~?:\\/]", " ", term).strip()
            must.append({"query_string": {"query": cleaned, "default_field": "text.folded", "analyze_wildcard": True}})
        else:
            must.append({"match": {"text.folded": term}})
    return {"bool": {"must": must}}


def chunk_stream(source: dict, lemma: bool) -> List[dict]:
    if lemma:
        out, lat = [], latin(source.get("lang"))
        for item in source.get("annotations") or []:
            if re.search(r"\w", item.get("form") or ""):
                out.append({"t": item["form"], "n": norm(item["form"]), "l": lemma_key(item.get("lemma") or "", lat), "lat": lat,
                            "u": item.get("ref") or ""})
        return out
    out = []
    for leaf in source.get("passages") or []:
        out += tokens(leaf.get("text") or "", leaf.get("ref") or "")
    return out


def scroll(es, body: dict, page: int = 100) -> Iterator[dict]:
    after = None
    while True:
        query = {**body, "size": page, "sort": [{"text_urn": "asc"}, {"chunk.index": "asc"}, {"id": "asc"}]}
        if after:
            query["search_after"] = after
        hits = es.search(index=config.CHUNKS_INDEX, body=query)["hits"]["hits"]
        if not hits:
            return
        yield from hits
        after = hits[-1]["sort"]
        if len(hits) < page:
            return


CONCORDANCES: "OrderedDict[tuple, dict]" = OrderedDict()
CONCORDANCE_LOCK = threading.Lock()
KEPT_HITS = int(os.getenv("CONCORDANCE_KEPT_HITS", "20000"))
MAX_HITS = int(os.getenv("CONCORDANCE_MAX_HITS", "5000"))
EXPORT_MAX = int(os.getenv("CONCORDANCE_EXPORT_MAX", "200000"))
EXPORT_HEAD = ["author_id", "author", "author_date", "work_id", "work", "work_date", "date_from", "date_to", "text_id", "text",
               "edition", "edition_year", "corpus", "lang", "ref", "left", "keyword", "right"]


def concordance_state(key: tuple) -> dict:
    with CONCORDANCE_LOCK:
        state = CONCORDANCES.get(key)
        if state is None:
            state = {"hits": [], "after": None, "done": False, "capped": False, "chunks": None, "texts": set(), "lock": threading.Lock()}
            CONCORDANCES[key] = state
        CONCORDANCES.move_to_end(key)
        while len(CONCORDANCES) > 1 and sum(len(item["hits"]) for item in CONCORDANCES.values()) > KEPT_HITS:
            CONCORDANCES.popitem(last=False)
        return state


def advance(es, state: dict, body: dict, tests: list, lemma: bool, width: int) -> None:
    query = {**body, "size": 100, "sort": [{"text_urn": "asc"}, {"chunk.index": "asc"}, {"id": "asc"}],
             "track_total_hits": state["chunks"] is None}
    if state["after"]:
        query["search_after"] = state["after"]
    found = es.search(index=config.CHUNKS_INDEX, body=query)["hits"]
    if state["chunks"] is None:
        state["chunks"] = found["total"]["value"]
    hits = found["hits"]
    strip = lambda items: [{"t": item["t"], "u": item["u"]} for item in items]
    labels = shape().labels
    for hit in hits:
        source = hit["_source"]
        stream = chunk_stream(source, lemma)
        info = describe(source, labels)
        for at in range(0, len(stream) - len(tests) + 1):
            if not all(test(stream[at + step]) for step, test in enumerate(tests)):
                continue
            end = at + len(tests)
            state["texts"].add(info["text"])
            state["hits"].append({
                "text": info["text"], "title": info["title"], "work": info["work"], "author": info["author"],
                "corpus": info["corpus_label"] or info["corpus"], "edition": info["edition"],
                "lang": info["lang"], "ref": stream[at]["u"], "pos": (info["chunk"]["index"] or 0) * 100000 + at,
                "left": strip(stream[max(0, at - width):at]), "kw": strip(stream[at:end]), "right": strip(stream[end:end + width]),
            })
        if len(state["hits"]) >= MAX_HITS:
            state["hits"], state["done"], state["capped"] = state["hits"][:MAX_HITS], True, True
            return
    if hits:
        state["after"] = hits[-1]["sort"]
    if len(hits) < 100:
        state["done"] = True


def concordance_ask() -> tuple:
    q = (request.args.get("q") or "").strip()
    mode = request.args.get("mode", "form")
    mode = mode if mode in MODES else "form"
    terms = q.split()
    lemma = mode == "lemma"
    tests = [term_test(term, lemma) for term in terms]
    query = {"bool": {"must": [candidates(terms, mode)], "filter": filters()}} if terms else None
    key = (q, mode, tuple(sorted(values("lang"))), tuple(sorted(values("corpus"))), tuple(sorted(values("scope"))),
           request.args.get("from", ""), request.args.get("to", ""), generation())
    return q, mode, lemma, tests, query, key


def count_now(name: str, es, q: str, query: dict, tests: list, lemma: bool) -> dict:
    total, texts, chunks = counts.count_matches(es, {"query": query}, tests, lemma)
    found = {"q": q, "total": total, "texts": texts, "chunks": chunks, "created": time.time()}
    tasks.write(name, found)
    return found


@blueprint.get("/concordance/count/")
def concordance_count_route():
    q, mode, lemma, tests, query, key = concordance_ask()
    if query is None:
        return jsonify({"q": q, "total": 0, "texts": 0, "pending": False})
    name = tasks.named("count", *key)
    found = tasks.read(name)
    if found and found.get("failed"):
        return jsonify({"message": f"the count is not available: {found['failed']}"}), 503
    if found:
        return jsonify({**found, "pending": False})
    try:
        es = indexer.client()
        chunks = es.count(index=config.CHUNKS_INDEX, body={"query": query})["count"]
        if chunks <= counts.COUNT_LIVE_CHUNKS:
            with counts.lock_for(name):
                found = tasks.read(name) or count_now(name, es, q, query, tests, lemma)
            return jsonify({**found, "pending": False})
    except Exception as error:
        return failed(error)
    tasks.start(name, "count", urlencode(request.args.to_dict(flat=False), doseq=True))
    return jsonify({"q": q, "pending": True, "chunks": chunks}), 202


@blueprint.get("/concordance/")
def concordance_route():
    q, mode, lemma, tests, query, ask = concordance_ask()
    width = min(30, max(1, request.args.get("width", 6, type=int)))
    page = max(1, request.args.get("page", 1, type=int))
    size = min(500, max(1, request.args.get("size", request.args.get("limit", 100, type=int), type=int)))
    out = {"q": q, "mode": mode, "width": width, "page": page, "size": size, "total": 0, "texts": 0, "chunks": 0,
           "complete": True, "more": False, "capped": False, "hits": []}
    if query is None:
        return jsonify(out)
    fields = SOURCE + (["annotations"] if lemma else ["passages.ref", "passages.text"])
    body = {"query": query, "_source": fields}
    key = (width, *ask)
    state = concordance_state(key)
    need = page * size
    try:
        with state["lock"]:
            es = indexer.client()
            while len(state["hits"]) <= need and not state["done"]:
                advance(es, state, body, tests, lemma, width)
            hits = state["hits"][need - size:need]
            out.update({"total": len(state["hits"]), "texts": len(state["texts"]), "chunks": state["chunks"] or 0,
                        "complete": state["done"], "capped": state["capped"], "more": len(state["hits"]) > need, "hits": hits})
    except Exception as error:
        with CONCORDANCE_LOCK:
            CONCORDANCES.pop(key, None)
        return failed(error)
    counted = tasks.read(tasks.named("count", *ask))
    if out["complete"] and not out["capped"]:
        out["counted"] = {"total": out["total"], "texts": out["texts"]}
    elif counted and not counted.get("failed"):
        out["counted"] = {"total": counted["total"], "texts": counted["texts"]}
    return jsonify(out)


def joined(items: List[dict]) -> str:
    out = []
    for index, item in enumerate(items):
        if index and item["u"] != items[index - 1]["u"]:
            out.append("/")
        out.append(item["t"])
    return " ".join(out)


def export_rows(info: dict, stream: List[dict], tests: list, width: int) -> Iterator[list]:
    author, work = info["author"], info["work"]
    span = work.get("range") or author.get("range") or {}
    for at in range(0, len(stream) - len(tests) + 1):
        if not all(test(stream[at + step]) for step, test in enumerate(tests)):
            continue
        end = at + len(tests)
        left, kw, right = stream[max(0, at - width):at], stream[at:end], stream[end:end + width]
        before = joined(left) + (" /" if left and left[-1]["u"] != kw[0]["u"] else "")
        after = ("/ " if right and right[0]["u"] != kw[-1]["u"] else "") + joined(right)
        yield [author.get("id") or "", author.get("name") or "", author.get("date") or "",
               work.get("urn") if work.get("urn") != info["text"] else "", work.get("title") or "", work.get("date") or "",
               span.get("gte", ""), span.get("lte", ""), info["text"], info["title"], info["edition"], info.get("year") or "",
               info["corpus_label"] or info["corpus"] or "", info["lang"], stream[at]["u"], before, joined(kw), after]


@blueprint.get("/concordance/export/")
def concordance_export_route():
    q, mode, lemma, tests, query, _ = concordance_ask()
    if query is None:
        return jsonify({"message": "missing: q"}), 400
    width = min(30, max(1, request.args.get("width", 6, type=int)))
    if not limits.EXPORT_LIMIT.try_acquire():
        return limits.busy_response(limits.EXPORT_LIMIT)
    fields = SOURCE + (["annotations.form", "annotations.lemma", "annotations.ref"] if lemma else ["passages.ref", "passages.text"])
    es, labels = indexer.client(), shape().labels

    def lines() -> Iterator[str]:
        out = io.StringIO()
        writer = csv.writer(out, lineterminator="\r\n")

        def take() -> str:
            text = out.getvalue()
            out.seek(0)
            out.truncate()
            return text

        sent = 0
        writer.writerow(EXPORT_HEAD)
        yield "\ufeff" + take()
        for hit in scroll(es, {"query": query, "_source": fields}, page=200):
            source = hit["_source"]
            for row in export_rows(describe(source, labels), chunk_stream(source, lemma), tests, width):
                writer.writerow(row)
                sent += 1
                if sent >= EXPORT_MAX:
                    break
            yield take()
            if sent >= EXPORT_MAX:
                break

    freed = []

    def release() -> None:
        if not freed:
            freed.append(True)
            limits.EXPORT_LIMIT.release()

    name = re.sub(r"\W+", "_", q).strip("_")[:40] or "export"
    response = Response(stream_with_context(lines()), mimetype="text/csv")
    response.call_on_close(release)
    response.headers["Content-Disposition"] = f"attachment; filename*=UTF-8''concordance-{quote(name)}.csv"
    response.headers["Cache-Control"] = "no-store"
    return response


@blueprint.get("/languages/")
def languages_route():
    try:
        found = indexer.client().search(index=config.CHUNKS_INDEX, body={
            "size": 0, "aggs": {"lang": {"terms": {"field": "lang", "size": 50}, "aggs": {"texts": {"cardinality": {"field": "text_urn"}}}}}})
    except Exception as error:
        return failed(error)
    buckets = found["aggregations"]["lang"]["buckets"]
    return jsonify({"languages": [{"id": item["key"], "chunks": item["doc_count"], "texts": item["texts"]["value"]} for item in buckets]})


def ingested() -> set:
    return set(db.session.scalars(select(NodeSource.collection_id).distinct()))


def live_texts() -> set:
    return set(db.session.scalars(select(Text.identifier).where(Text.state.isnot(None))))


def parents_of(snap) -> Dict[int, List[int]]:
    parents: Dict[int, List[int]] = {}
    for parent, children in snap.children.items():
        for child in children:
            parents.setdefault(child, []).append(parent)
    return parents


def path_of(snap, parents: Dict[int, List[int]], key: int) -> List[str]:
    out, seen = [], {key}
    current = key
    while True:
        above = [item for item in parents.get(current, []) if item not in seen and snap.nodes[item].identifier != config.ROOT_ID]
        if not above:
            return list(reversed(out))
        current = min(above)
        seen.add(current)
        out.append(snap.nodes[current].title)


TYPES = {"author": "author", "auteur": "author", "person": "author", "personne": "author", "textgroup": "author",
         "work": "work", "oeuvre": "work", "opus": "work", "group": "group", "group of works": "group", "groupe": "group",
         "groupe d'oeuvres": "group", "work group": "group", "workgroup": "group", "collection": "collection", "corpus": "corpus"}
ORDER = {"corpus": 0, "collection": 1, "group": 2, "author": 3, "work": 4, "text": 5}
ALT_TERMS = {"alternative", "title", "altname", "altlabel", "alternatename", "othername"}
PAGE = 100
BIBLISSIMA = re.compile(r"(?:\bbiblissima\s*:\s*|data\.biblissima\.fr/(?:entity/|w/Item:|wiki/Item:))(Q\d+)\b", re.I)


class Shape(NamedTuple):
    kinds: Dict[int, str]
    below: Dict[int, Set[str]]
    langs: Dict[int, Counter]
    words: Dict[int, str]
    titles: Dict[int, str]
    text_langs: Dict[str, str]
    alts: Dict[int, List[str]]
    heads: Dict[int, str]
    snap: Any
    corpus_texts: Dict[str, Set[str]]
    text_corpus: Dict[str, str]
    labels: Dict[str, str]
    bibl: Dict[int, str]


def loose(value: str) -> str:
    return fold(value).replace("j", "i").replace("v", "u")


def declared_type(value) -> Optional[str]:
    items = value if isinstance(value, list) else [value]
    for item in items:
        text = item.get("value") if isinstance(item, dict) else item
        text = fold(str(text or "")).replace("\u2019", "'").replace("\u0153", "oe").strip().rstrip("/").rsplit("/", 1)[-1].rsplit("#", 1)[-1]
        if text in TYPES:
            return TYPES[text]
    return None


def term_name(term) -> str:
    return re.split(r"[:/#}]", str(term or ""))[-1].lower()


def texts_of(value) -> List[str]:
    out = []
    for item in value if isinstance(value, list) else [value]:
        text = " ".join(str((item.get("value") if isinstance(item, dict) else item) or "").split())
        if text:
            out.append(text)
    return out


def biblissima_of(core: dict, more: dict) -> Optional[str]:
    for group in (core, more):
        for term, value in group.items():
            if term_name(term) in ("identifier", "source", "relation", "biblissima", "sameas", "seealso"):
                for text in texts_of(value):
                    found = BIBLISSIMA.search(text)
                    if found:
                        return found.group(1).upper()
    return None


def node_meta() -> Tuple[Dict[int, str], Dict[int, List[str]], Dict[int, List[str]], Dict[int, str]]:
    declared, alts, creators, bibl = {}, {}, {}, {}
    for key, resource, core, more in db.session.query(Collection.id, Collection.resource, Collection.dublin_core, Collection.extensions):
        core, more = core or {}, more or {}
        kind = None if resource else declared_type(core.get("type")) if core.get("type") else None
        if kind:
            declared[key] = kind
        names = [text for group in (core, more) for term, value in group.items() if term_name(term) in ALT_TERMS for text in texts_of(value)]
        if names:
            alts[key] = names
        if core.get("creator"):
            creators[key] = texts_of(core["creator"])
        found = biblissima_of(core, more)
        if found:
            bibl[key] = found
    return declared, alts, creators, bibl


def build_shape(snap) -> Shape:
    parents = parents_of(snap)
    rows = db.session.execute(select(Text.identifier, Text.lang, Text.corpus_id).where(Text.state.isnot(None))).all()
    text_langs = {urn: lang for urn, lang, _ in rows}
    corpora = {item.id: item for item in Corpus.query.all()}
    corpus_texts: Dict[str, Set[str]] = {}
    text_corpus: Dict[str, str] = {}
    for urn, _, corpus_id in rows:
        top = corpora[corpus_id].root if corpus_id in corpora else None
        if top:
            corpus_texts.setdefault(top, set()).add(urn)
            text_corpus[urn] = top
    labels = {}
    for item in corpora.values():
        key = snap.by_identifier.get(item.root or "")
        labels[item.name] = snap.nodes[key].title if key is not None else item.name
    root = snap.by_identifier.get(config.ROOT_ID)
    declared, named, creators, bibl = node_meta()
    kinds: Dict[int, str] = {}
    below: Dict[int, Set[str]] = {}

    def walk(key: int, seen: frozenset) -> Set[str]:
        if key in below:
            return below[key]
        node = snap.nodes[key]
        if node.resource:
            below[key] = {node.identifier} if node.identifier in text_langs else set()
            kinds[key] = "text"
            return below[key]
        found: Set[str] = set()
        kids = [child for child in snap.children.get(key, []) if child in snap.nodes and child not in seen]
        for child in kids:
            found |= walk(child, seen | {key})
        below[key] = found
        kinds[key] = declared.get(key) or kind_of(node, kids, [kinds.get(child) for child in kids], root in parents.get(key, []))
        return found

    for key in snap.nodes:
        walk(key, frozenset())
    langs = {key: Counter(text_langs.get(item) or "" for item in found) for key, found in below.items() if not snap.nodes[key].resource}
    titles, words, alts, heads = {}, {}, {}, {}
    for key, node in snap.nodes.items():
        titles[key] = node.title
        names = [*named.get(key, [])]
        if kinds.get(key) in ("author", "group"):
            names += creators.get(key, []) + [name for child in snap.children.get(key, [])[:50] for name in creators.get(child, [])]
        names = [name for name in dict.fromkeys(names) if fold(name) != fold(node.title)][:8]
        if names:
            alts[key] = names
        above = [snap.nodes[item].title for item in parents.get(key, []) if item != root]
        heads[key] = loose(" ".join([node.title, *above]))
        words[key] = loose(" ".join([node.title, node.description or "", node.identifier, *above, *names, *creators.get(key, [])]))
    return Shape(kinds, below, langs, words, titles, text_langs, alts, heads, snap, corpus_texts, text_corpus, labels, bibl)


def texts_stamp() -> tuple:
    found = db.session.execute(select(func.count(Text.id), func.sum(Text.id), func.sum(func.length(Text.lang)),
                                      func.sum(func.unicode(Text.lang)), func.sum(Text.corpus_id)).where(Text.state.isnot(None))).first()
    roots = db.session.execute(select(func.group_concat(Corpus.name + "=" + func.coalesce(Corpus.root, "")))).scalar()
    return (*found, roots)


hierarchy.derive("shape", build_shape, texts_stamp)


def shape() -> Shape:
    return hierarchy.derived("shape")


def kind_of(node, kids: List[int], kinds: List[Optional[str]], top: bool) -> str:
    if top:
        return "corpus"
    match = re.match(r"^urn:cts:[^:]+:([^:]+)$", node.identifier)
    if match:
        return "author" if match.group(1).count(".") == 0 else "work"
    if kids and all(kind == "text" for kind in kinds):
        return "work"
    if kids and all(kind == "work" for kind in kinds):
        return "author"
    return "collection"


def scope_item(found: Shape, parents: Dict[int, List[int]], key: int) -> dict:
    snap = found.snap
    node = snap.nodes[key]
    item = {"type": "edition" if node.resource else "collection", "id": node.identifier, "label": node.title,
            "kind": found.kinds.get(key, "collection"), "path": path_of(snap, parents, key)[-2:]}
    if not node.resource:
        item["count"] = size_of(found, key)
        return item
    top = snap.by_identifier.get(found.text_corpus.get(node.identifier) or "")
    if top is not None and snap.nodes[top].title not in item["path"]:
        item["path"] = [snap.nodes[top].title, *item["path"]]
    return item


def hit(word: str, text: str) -> bool:
    return word in text or len(word) > 5 and word[:-2] in text


def matches(found: Shape, key: int, words: List[str]) -> int:
    text = found.words.get(key, "")
    return sum(1 for word in words if hit(word, text))


def ranked(q: str, keys: Iterable, found: Shape) -> List[int]:
    words = [word for word in loose(q).split() if word]
    if not words:
        return sorted(keys, key=lambda key: (ORDER.get(found.kinds.get(key), 9), fold(found.titles.get(key, ""))))
    keys = list(keys)
    hits = [key for key in keys if matches(found, key, words) == len(words)]
    if not hits and len(words) > 1:
        long = [word for word in words if len(word) > 3]
        hits = [key for key in keys if long and matches(found, key, long)]
    first = words[0]

    def rank(key):
        title = loose(found.titles.get(key, ""))
        names = [title, *(loose(name) for name in found.alts.get(key, []))]
        return (0 if any(name.startswith(first) for name in names) else 1 if any(first in name for name in names) else 2,
                -matches(found, key, words), ORDER.get(found.kinds.get(key), 9), -len(found.below.get(key, ())), title)
    return sorted(hits, key=rank)


def alias(found: Shape, key: int, q: str) -> Optional[str]:
    words = [word for word in loose(q).split() if word]
    if not words or all(hit(word, found.heads.get(key, "")) for word in words):
        return None
    return next((name for name in found.alts.get(key, []) if any(hit(word, loose(name)) for word in words)), None)


def aliased(item: dict, found: Shape, key: int, q: str) -> dict:
    name = alias(found, key, q)
    return {**item, "also": name} if name else item


def first_letter(label: str) -> str:
    folded = fold(label).lstrip(" \"'([")
    return (folded[:1] or "#").upper()


@blueprint.get("/scopes/")
def scopes_route():
    q = request.args.get("q") or ""
    types = [item for item in (request.args.get("types") or "collection,edition").split(",") if item]
    limit = min(30, max(1, request.args.get("limit", 8, type=int)))
    found, mine = shape(), ingested()
    snap = found.snap
    keys: Dict[str, list] = {"collection": [], "edition": []}
    for key, node in snap.nodes.items():
        kind = "edition" if node.resource else "collection"
        if kind not in types or node.identifier == config.ROOT_ID:
            continue
        if node.resource and node.identifier not in found.text_langs or not node.resource and (key not in mine or not found.below.get(key)):
            continue
        keys[kind].append(key)
    items, parents = [], parents_of(snap)
    for kind in ("collection", "edition"):
        for key in ranked(q, keys[kind], found)[:limit]:
            items.append(aliased(scope_item(found, parents, key), found, key, q))
    return jsonify({"items": items})


@blueprint.get("/scopes/<kind>/<path:identifier>")
def scope_route(kind, identifier):
    found = shape()
    snap = found.snap
    key = snap.by_identifier.get(identifier)
    if key is None or (kind == "edition") != snap.nodes[key].resource:
        return jsonify({"message": "unknown scope"}), 404
    return jsonify(scope_item(found, parents_of(snap), key))


def dublin(collection: Optional[Collection]) -> List[dict]:
    out = []
    for term, items in ((collection.dublin_core or {}) if collection is not None else {}).items():
        shown = []
        for item in items if isinstance(items, list) else [items]:
            text = item.get("value") if isinstance(item, dict) else item
            if text and str(text).strip():
                shown.append({"value": " ".join(str(text).split()), "lang": item.get("lang") if isinstance(item, dict) else None})
        if shown:
            out.append({"term": term, "values": shown})
    return out


def page_args() -> Tuple[int, int]:
    start = max(0, request.args.get("start", 0, type=int))
    limit = min(500, max(1, request.args.get("limit", PAGE, type=int)))
    return start, limit


def parent_items(snap, found: Shape, parents: Dict[int, List[int]], key: int) -> List[dict]:
    out = []
    for above in parents.get(key, []):
        node = snap.nodes.get(above)
        if node is None or node.resource or node.identifier == config.ROOT_ID:
            continue
        out.append({"id": node.identifier, "label": node.title, "kind": found.kinds.get(above, "collection"),
                    "path": path_of(snap, parents, above)})
    return sorted(out, key=lambda item: (len(item["path"]), fold(item["label"])))


def unsure(response, waiting: bool):
    if waiting:
        response.headers["Cache-Control"] = "no-cache"
    return response


def members(found: Shape, identifier: str) -> Optional[Set[str]]:
    if not identifier or identifier == config.ROOT_ID:
        return None
    if identifier in found.corpus_texts:
        return found.corpus_texts[identifier]
    key = found.snap.by_identifier.get(identifier)
    return found.below.get(key) if key is not None else None


def size_of(found: Shape, key: int) -> int:
    below = found.below.get(key, set())
    mine = found.corpus_texts.get(found.snap.nodes[key].identifier)
    return len(below & mine) if mine is not None else len(below)


def edition_of(found: Shape, urn: str, sizes: Dict[str, int], sources: Dict[str, str]) -> dict:
    top = found.text_corpus.get(urn)
    key = found.snap.by_identifier.get(top or "")
    out = {"lang": found.text_langs.get(urn) or "", "tokens": sizes.get(urn), "corpus": top or "",
           "corpus_label": found.snap.nodes[key].title if key is not None else ""}
    if sources.get(urn):
        out["source"] = sources[urn]
    return out


def edition_items(found: Shape, urns: Iterable[str], sizes: Dict[str, int], sources: Dict[str, str], limit: int = 20) -> List[dict]:
    snap = found.snap
    keys = [snap.by_identifier[urn] for urn in urns if urn in snap.by_identifier]
    keys.sort(key=lambda item: (fold(snap.nodes[item].title), snap.nodes[item].identifier))
    out = []
    for item in keys[:limit]:
        urn = snap.nodes[item].identifier
        out.append({"id": urn, "label": snap.nodes[item].title, **edition_of(found, urn, sizes, sources),
                    **({"biblissima": found.bibl[item]} if item in found.bibl else {})})
    return out


def langs_of(found: Shape, urns: Iterable[str]) -> Counter:
    return Counter(found.text_langs.get(urn) or "" for urn in urns)


@blueprint.get("/browse/")
def browse_route():
    identifier = (request.args.get("id") or "").strip() or config.ROOT_ID
    within = (request.args.get("within") or "").strip()
    q = (request.args.get("q") or "").strip()
    letter = (request.args.get("letter") or "").strip().upper()
    start, limit = page_args()
    found = shape()
    snap = found.snap
    key = snap.by_identifier.get(identifier)
    if key is None or snap.nodes[key].resource:
        return jsonify({"message": "unknown collection"}), 404
    node = snap.nodes[key]
    top = identifier == config.ROOT_ID
    pool = members(found, within) if within else found.corpus_texts.get(identifier)
    sizes, sources = counts.census(), counts.titles()

    def own(child: int) -> Set[str]:
        below = found.below.get(child, set())
        mine = found.corpus_texts.get(snap.nodes[child].identifier) if top else pool
        return below & mine if mine is not None else below

    kids = [(child, texts) for child in snap.children.get(key, []) if child in snap.nodes for texts in [own(child)] if texts]
    kids.sort(key=lambda pair: (ORDER.get(found.kinds.get(pair[0]), 9), fold(snap.nodes[pair[0]].title)))
    size = len(kids)
    letters = sorted({first_letter(snap.nodes[child].title) for child, _ in kids})
    if letter:
        kids = [pair for pair in kids if first_letter(snap.nodes[pair[0]].title) == letter]
    if q:
        words = [word for word in loose(q).split() if word]
        own = lambda child: loose(" ".join([snap.nodes[child].title, snap.nodes[child].identifier, *found.alts.get(child, [])]))
        kids = [pair for pair in kids if all(hit(word, own(pair[0])) for word in words)]
    children = []
    for child, texts in kids[start:start + limit]:
        other = snap.nodes[child]
        item = {"id": other.identifier, "label": other.title, "kind": found.kinds.get(child, "collection"),
                "tokens": counts.tokens_of(texts, sizes)}
        if child in found.bibl:
            item["biblissima"] = found.bibl[child]
        if other.resource:
            item.update(edition_of(found, other.identifier, sizes, sources))
        else:
            item["count"] = len(texts)
            mixed = found.langs.get(child, Counter()) if texts is found.below.get(child) else langs_of(found, texts)
            item["langs"] = [lang for lang, _ in mixed.most_common() if lang]
            if item["count"] == 1:
                item["text"] = next(iter(texts))
            if item["kind"] == "work":
                item["editions"] = edition_items(found, texts, sizes, sources)
        children.append(item)
    kinds = Counter(found.kinds.get(child, "collection") for child, _ in kids)
    path = [] if top else ancestors(identifier)
    for item in path:
        item["kind"] = found.kinds.get(snap.by_identifier.get(item["id"]), "collection")
    row = Collection.query.filter_by(identifier=identifier).first()
    everything = found.below.get(key, set())
    scope = everything & pool if pool is not None and not top else everything
    mixed = found.langs.get(key, Counter()) if scope is everything else langs_of(found, scope)
    langs = [{"id": lang, "texts": count} for lang, count in mixed.most_common() if lang]
    total = counts.tokens_of(scope, sizes)
    out = {
        "id": node.identifier, "label": node.title, "kind": "root" if top else found.kinds.get(key, "collection"),
        "description": node.description or "", "count": len(scope), "langs": langs,
        "tokens": total,
        "meta": dublin(row), "path": path, "parents": parent_items(snap, found, parents_of(snap), key), "alts": found.alts.get(key, []),
        "children": children, "kinds": dict(kinds), "total": len(kids), "start": start, "limit": limit,
        "more": start + limit < len(kids), "size": size, "letters": letters, "q": q, "letter": letter,
    }
    if key in found.bibl:
        out["biblissima"] = found.bibl[key]
    if within:
        out["within"] = within
    if not top and pool is not None and scope is not everything:
        others = everything - pool
        if others and found.kinds.get(key) == "work":
            out["others"] = edition_items(found, others, sizes, sources, limit=50)
        out["elsewhere"] = len(others)
    return unsure(jsonify(out), total is None)


@blueprint.get("/authors/")
def authors_route():
    lang = (request.args.get("lang") or "").strip()
    q = (request.args.get("q") or "").strip()
    letter = (request.args.get("letter") or "").strip().upper()
    start, limit = page_args()
    found = shape()
    snap = found.snap
    sizes = {}
    for key, kind in found.kinds.items():
        if kind not in ("author", "group"):
            continue
        count = found.langs.get(key, Counter()).get(lang, 0) if lang else len(found.below.get(key, ()))
        if count:
            sizes[key] = count
    letters = sorted({first_letter(found.titles.get(key, "")) for key in sizes})
    keys = [key for key in sizes if not letter or first_letter(found.titles.get(key, "")) == letter]
    keys = ranked(q, keys, found) if q else sorted(keys, key=lambda key: fold(found.titles.get(key, "")))
    top = max(sizes, key=lambda key: (sizes[key], -len(found.titles.get(key, ""))), default=None)
    items = [aliased({"id": snap.nodes[key].identifier, "label": snap.nodes[key].title, "kind": found.kinds[key], "count": sizes[key]}, found, key, q)
             for key in keys[start:start + limit]]
    return jsonify({"lang": lang, "q": q, "letter": letter, "letters": letters, "total": len(keys), "start": start, "limit": limit,
                    "more": start + limit < len(keys), "top": snap.nodes[top].identifier if top is not None else None, "authors": items})


def units_of(identifier: str) -> List[str]:
    row = Collection.query.filter_by(identifier=identifier).first()
    trees = (row.citeStructure or {}) if row is not None else {}
    node = trees.get(row.default_tree or "default") if trees else None
    node = node or (next(iter(trees.values()), None) if trees else None)
    out = []
    while isinstance(node, dict):
        out.append(node.get("citeType") or "")
        node = (node.get("citeStructure") or [None])[0]
    return out


def ancestors(identifier: str) -> List[dict]:
    snap = hierarchy.snapshot()
    key = snap.by_identifier.get(identifier)
    if key is None:
        return []
    parents, out, seen = parents_of(snap), [], {key}
    current = key
    while True:
        above = [item for item in parents.get(current, []) if item not in seen and snap.nodes[item].identifier != config.ROOT_ID]
        if not above:
            return list(reversed(out))
        current = min(above)
        seen.add(current)
        out.append({"id": snap.nodes[current].identifier, "label": snap.nodes[current].title})


def also_in(identifier: str, chain: List[dict]) -> List[dict]:
    snap = hierarchy.snapshot()
    parents, seen, out = parents_of(snap), {item["id"] for item in chain}, []
    key = snap.by_identifier.get(identifier)
    for item in ([key] + parents.get(key, [])) if key is not None else []:
        for above in parents.get(item, []):
            node = snap.nodes[above]
            if node.identifier != config.ROOT_ID and not node.resource and node.identifier not in seen:
                seen.add(node.identifier)
                out.append({"id": node.identifier, "label": node.title})
    return out


TEI = "{http://www.tei-c.org/ns/1.0}"
NAMES = (f"{TEI}name", f"{TEI}persName", f"{TEI}orgName")
HEADERS: "OrderedDict[tuple, dict]" = OrderedDict()


def words_of(element) -> str:
    return " ".join("".join(element.itertext()).split())


def role_of(resp) -> str:
    parts = [resp.text or ""]
    for child in resp:
        if child.tag not in NAMES:
            parts.append("".join(child.itertext()))
        parts.append(child.tail or "")
    return " ".join("".join(parts).split()).strip(" ,;:")


def header_of(path: Optional[str]) -> dict:
    try:
        key = (path, os.path.getmtime(path))
    except (OSError, TypeError):
        return {"responsibles": [], "printed": []}
    if key in HEADERS:
        return HEADERS[key]
    found = {"responsibles": [], "printed": []}
    try:
        for _, header in etree.iterparse(path, events=("end",), tag=f"{TEI}teiHeader"):
            stmts = [*header.iterfind(f"{TEI}fileDesc/{TEI}titleStmt/{TEI}respStmt"), *header.iterfind(f"{TEI}fileDesc/{TEI}editionStmt/{TEI}respStmt")]
            found["responsibles"] = [item for item in (statement(stmt) for stmt in stmts[:12]) if item]
            bibls = header.iterfind(f"{TEI}fileDesc/{TEI}sourceDesc//*")
            found["printed"] = [item for item in (printed_of(bibl) for bibl in bibls if bibl.tag in BIBLS) if item][:4]
            break
    except (etree.XMLSyntaxError, OSError):
        pass
    HEADERS[key] = found
    while len(HEADERS) > 200:
        HEADERS.popitem(last=False)
    return found


BIBLS = (f"{TEI}bibl", f"{TEI}biblStruct", f"{TEI}biblFull")
SERIES = (f"{TEI}series", f"{TEI}seriesStmt")


def printed_of(bibl) -> Optional[dict]:
    if any(above.tag in BIBLS for above in bibl.iterancestors()):
        return None
    scopes = []
    for scope in bibl.iter(f"{TEI}biblScope", f"{TEI}citedRange"):
        value = words_of(scope) or "-".join(item for item in (scope.get("from"), scope.get("to")) if item)
        if not value:
            continue
        above = scope.getparent()
        series = words_of(above.find(f"{TEI}title")) if above.tag in SERIES and above.find(f"{TEI}title") is not None else ""
        scopes.append({"unit": (scope.get("unit") or scope.get("type") or "").strip().lower(), "value": value, **({"series": series} if series else {})})
    if not scopes:
        return None
    titles = [item for item in bibl.iter(f"{TEI}title") if not any(above.tag in SERIES for above in item.iterancestors())]
    return {"title": words_of(titles[0]) if titles else "", "scopes": scopes[:12]}


def statement(stmt) -> Optional[dict]:
    org = ", ".join(words_of(item) for item in stmt.iterfind(f"{TEI}orgName") if words_of(item))
    role = "; ".join(role for role in (role_of(item) for item in stmt.iterfind(f"{TEI}resp")) if role)
    names = [words_of(item) for item in stmt.iter(f"{TEI}name", f"{TEI}persName") if words_of(item)]
    names = list(dict.fromkeys(names))
    if not (org or names):
        return None
    return {"org": org, "role": role, "names": names}


def section_key(leaf: dict, index: int) -> str:
    parents = leaf.get("parent_refs") or []
    return parents[-1] if parents else f"chunk:{index}"


def outline(es, urn: str, units: List[str]) -> dict:
    sections: "OrderedDict[str, dict]" = OrderedDict()
    toc: List[dict] = []
    nodes: Dict[str, dict] = {}
    words = 0
    body = {"query": {"bool": {"filter": [{"term": {"text_urn": urn}}]}},
            "_source": ["passages.ref", "passages.parent_refs", "chunk.index", "chunk.start", "chunk.end", "chunk.title", "words"]}
    for hit in scroll(es, body, page=200):
        source = hit["_source"]
        chunk = source.get("chunk") or {}
        index = chunk.get("index") or 0
        words += source.get("words") or 0
        for leaf in source.get("passages") or []:
            key = section_key(leaf, index)
            parents = leaf.get("parent_refs") or []
            if key not in sections:
                title = chunk.get("title") if chunk.get("start") == leaf.get("ref") else None
                if parents:
                    unit = units[len(parents) - 1] if len(parents) - 1 < len(units) else ""
                    label = title or (f"{unit.capitalize()} {key}" if unit else key)
                    ref = key
                else:
                    label, ref = title or f"{chunk.get('start')} – {chunk.get('end')}", f"{chunk.get('start')}–{chunk.get('end')}"
                sections[key] = {"id": key, "ref": ref, "label": label, "chunks": [], "lines": 0}
                chain = parents[:-1] if parents else []
                level = toc
                for depth, name in enumerate(chain):
                    if name not in nodes:
                        unit = units[depth] if depth < len(units) else ""
                        nodes[name] = {"id": name, "ref": name, "label": f"{unit.capitalize()} {name}" if unit else name, "children": []}
                        level.append(nodes[name])
                    level = nodes[name]["children"]
                level.append({"id": key, "ref": ref, "label": label})
            if index not in sections[key]["chunks"]:
                sections[key]["chunks"].append(index)
            sections[key]["lines"] += 1
    return {"sections": sections, "toc": toc, "words": words}


@blueprint.get("/read/")
def read_route():
    urn = (request.args.get("text") or "").strip()
    if not urn:
        return jsonify({"message": "missing: text"}), 400
    es = indexer.client()
    try:
        first = es.search(index=config.CHUNKS_INDEX, body={
            "query": {"bool": {"filter": [{"term": {"text_urn": urn}}]}}, "size": 1, "sort": [{"chunk.index": "asc"}],
            "_source": SOURCE + ["edition", "verse", "work.creator"]})["hits"]["hits"]
        if not first:
            return jsonify({"message": "this text is not in the index"}), 404
        plan = outline(es, urn, units_of(urn))
        sections = plan["sections"]
        keys = list(sections)
        wanted = request.args.get("sec") or ""
        ref = request.args.get("ref") or ""
        if wanted not in sections and ref:
            found = es.search(index=config.CHUNKS_INDEX, body={
                "query": {"bool": {"filter": [{"term": {"text_urn": urn}}, {"nested": {"path": "passages", "query": {"term": {"passages.ref": ref}}}}]}},
                "size": 1, "_source": ["passages.ref", "passages.parent_refs", "chunk.index"]})["hits"]["hits"]
            for hit in found:
                for leaf in hit["_source"].get("passages") or []:
                    if leaf.get("ref") == ref:
                        wanted = section_key(leaf, (hit["_source"].get("chunk") or {}).get("index") or 0)
        wanted = wanted if wanted in sections else (keys[0] if keys else "")
        lines = []
        if wanted:
            hits = es.search(index=config.CHUNKS_INDEX, body={
                "query": {"bool": {"filter": [{"term": {"text_urn": urn}}, {"terms": {"chunk.index": sections[wanted]["chunks"]}}]}},
                "size": len(sections[wanted]["chunks"]), "sort": [{"chunk.index": "asc"}],
                "_source": ["passages.ref", "passages.parent_refs", "passages.text", "chunk.index"]})["hits"]["hits"]
            for hit in hits:
                index = (hit["_source"].get("chunk") or {}).get("index") or 0
                for leaf in hit["_source"].get("passages") or []:
                    if section_key(leaf, index) == wanted:
                        lines.append({"ref": leaf.get("ref"), "sec": wanted, "text": squeeze(leaf.get("text") or "").strip()})
    except Exception as error:
        return failed(error)
    source = first[0]["_source"]
    chain = ancestors(urn)
    row = Text.query.filter(Text.identifier == urn, Text.state.isnot(None)).first()
    corpus = db.session.get(Corpus, row.corpus_id) if row is not None else None
    at = keys.index(wanted) if wanted in keys else -1
    found = shape()
    info = describe(source, found.labels)
    known = {"text": urn, "work": info["work"]["urn"], "author": info["author"]["id"]}
    bibl = {name: found.bibl[key] for name, value in known.items()
            for key in [found.snap.by_identifier.get(value or "")] if key in found.bibl}
    return jsonify({
        **info, "verse": bool(source.get("verse")), "edition": source.get("edition") or {}, "biblissima": bibl,
        **header_of(row.stored if row is not None else None),
        "toc": plan["toc"], "sections": [{key: value for key, value in item.items() if key != "chunks"} for item in sections.values()],
        "section": wanted, "prev": keys[at - 1] if at > 0 else None, "next": keys[at + 1] if 0 <= at < len(keys) - 1 else None,
        "lines": lines, "words": plan["words"], "collections": chain, "also": also_in(urn, chain),
        "path": row.path if row is not None else None, "updated": row.updated.isoformat() if row is not None and row.updated else None,
        "source": corpus.source if corpus is not None else None, "commit": corpus.commit if corpus is not None else None,
        "corpus_root": corpus.root if corpus is not None else None,
        "lemmas": taggers.runs(row.tagged) if row is not None and row.tagged else [],
    })


TSV_TYPES = ("text/tab-separated-values", "tsv")


def tsv_cell(value) -> str:
    return " ".join(str(value or "").split())


def inside(wanted: str, leaf: tuple) -> bool:
    return leaf[0] == wanted or wanted in leaf[1]


def picked_refs(es, urn: str, ref: str = "", start: str = "", end: str = "") -> Optional[List[str]]:
    body = {"query": {"bool": {"filter": [{"term": {"text_urn": urn}}]}}, "_source": ["passages.ref", "passages.parent_refs"]}
    leaves = [(leaf.get("ref") or "", leaf.get("parent_refs") or []) for hit in scroll(es, body, page=200)
              for leaf in hit["_source"].get("passages") or []]
    if not leaves:
        return None
    if ref:
        return [leaf[0] for leaf in leaves if inside(ref, leaf)]
    if start and end:
        first = next((at for at, leaf in enumerate(leaves) if inside(start, leaf)), None)
        last = next((at for at in range(len(leaves) - 1, -1, -1) if inside(end, leaves[at])), None)
        if first is None or last is None or last < first:
            return []
        return [leaf[0] for leaf in leaves[first:last + 1]]
    return [leaf[0] for leaf in leaves]


def token_rows(es, urn: str, refs: List[str], whole: bool) -> Iterator[list]:
    wanted = set(refs)
    query = [{"term": {"text_urn": urn}}]
    if not whole:
        query.append({"nested": {"path": "passages", "query": {"terms": {"passages.ref": sorted(wanted)}}}})
    body = {"query": {"bool": {"filter": query}}, "_source": ["passages.ref", "passages.text", "annotations"]}
    for hit in scroll(es, body, page=50):
        source = hit["_source"]
        notes = source.get("annotations") or []
        if notes:
            for item in notes:
                if whole or item.get("ref") in wanted:
                    yield [item.get("form"), item.get("lemma"), item.get("pos"), item.get("ref")]
            continue
        for leaf in source.get("passages") or []:
            if whole or leaf.get("ref") in wanted:
                for word in TOKEN.findall(leaf.get("text") or ""):
                    yield [word, "", "", leaf.get("ref")]


def tokens_response(urn: str, ref: str = "", start: str = "", end: str = ""):
    if not urn:
        return jsonify({"message": "Resource parameter was not provided"}), 400
    if ref and (start or end):
        return jsonify({"message": "You cannot provide a ref parameter as well as start or end"}), 400
    if bool(start) != bool(end):
        return jsonify({"message": "Range is missing one of its parameters (start or end)"}), 400
    es = indexer.client()
    try:
        refs = picked_refs(es, urn, ref, start, end)
    except Exception as error:
        return failed(error)
    if refs is None:
        return jsonify({"message": f"Unknown resource `{urn}`"}), 404
    if not refs:
        return jsonify({"message": "Unknown reference in the requested tree."}), 404
    whole = not (ref or start)
    name = re.sub(r"[^\w.-]+", "_", urn.split(":")[-1] or "text") + ("" if whole else "_" + re.sub(r"[^\w.-]+", "_", ref or f"{start}-{end}"))

    def lines() -> Iterator[str]:
        yield "form\tlemma\tpos\tref\n"
        for row in token_rows(es, urn, refs, whole):
            yield "\t".join(tsv_cell(value) for value in row) + "\n"

    return Response(stream_with_context(lines()), mimetype="text/tab-separated-values",
                    headers={"Content-Disposition": f'attachment; filename="{name}.tsv"'})


TOP = 50
SPLIT = 30
SPREAD_MAX_CHUNKS = int(os.getenv("STATS_SPREAD_MAX_CHUNKS", "3000"))
SPREAD_LIVE_CHUNKS = int(os.getenv("STATS_SPREAD_LIVE_CHUNKS", "300"))


def generation() -> str:
    count, last = db.session.execute(select(func.count(Text.id), func.max(Text.updated))).first()
    return f"{config.CHUNKS_INDEX}:{count}:{last}"


def scope_filter(scope: str) -> List[dict]:
    if scope.startswith("lang:"):
        return [{"term": {"lang": scope[5:]}}]
    texts = scope_texts([scope]) if scope else None
    return [] if texts is None else [{"terms": {"text_urn": sorted(texts)}}]


def split_of(scope: str, source: dict, parents: List[str]) -> tuple:
    if scope.startswith("collection:") or not scope:
        return source.get("text_urn"), source.get("text_title") or source.get("text_urn")
    if parents:
        return parents[0], parents[0]
    chunk = source.get("chunk") or {}
    return f"chunk:{chunk.get('index') or 0}", f"{chunk.get('start')}–{chunk.get('end')}"


def spread_query(scope: str, mode: str, wanted: str) -> dict:
    return {"bool": {"must": [candidates([norm(wanted)], "lemma" if mode == "lemma" else "form")], "filter": scope_filter(scope)}}


def single_scope(scope: str) -> bool:
    return scope.startswith("work:") or scope.startswith("edition:") or scope.startswith("text:")


def spread(scope: str, mode: str, wanted: str) -> List[tuple]:
    lemma = mode == "lemma"
    test = term_test(wanted, lemma)
    counts: "OrderedDict[str, list]" = OrderedDict()
    single = single_scope(scope)
    es = indexer.client()
    query = spread_query(scope, mode, wanted)
    if not single and es.count(index=config.CHUNKS_INDEX, body={"query": query})["count"] > SPREAD_MAX_CHUNKS:
        return []
    sizes: Dict[str, int] = {}
    if single:
        body = {"query": {"bool": {"filter": scope_filter(scope)}},
                "_source": ["text_urn", "passages.parent_refs", "passages.text", "chunk.index", "chunk.start", "chunk.end"]}
        for hit in scroll(es, body, page=200):
            source = hit["_source"]
            for leaf in source.get("passages") or []:
                key, label = split_of(scope, source, leaf.get("parent_refs") or [])
                counts.setdefault(key, [label, 0])
                sizes[key] = sizes.get(key, 0) + len(TOKEN.findall(leaf.get("text") or ""))
    else:
        from .counts import census
        sizes = census()
    fields = ["text_urn", "text_title", "lang", "chunk.index", "chunk.start", "chunk.end"]
    if lemma:
        fields += ["annotations.lemma"] + (["annotations.ref", "passages.ref", "passages.parent_refs"] if single else [])
    else:
        fields += ["passages.text"] + (["passages.parent_refs"] if single else [])
    seen: Dict = {}
    for hit in scroll(es, {"query": query, "_source": fields}, page=200):
        source = hit["_source"]
        if lemma:
            lat = latin(source.get("lang"))
            above = {leaf.get("ref"): leaf.get("parent_refs") or [] for leaf in source.get("passages") or []}
            for item in source.get("annotations") or []:
                name = item.get("lemma") or ""
                found = seen.get((name, lat))
                if found is None:
                    found = seen[(name, lat)] = test({"l": lemma_key(name, lat), "lat": lat})
                if found:
                    key, label = split_of(scope, source, above.get(item.get("ref"), []))
                    counts.setdefault(key, [label, 0])[1] += 1
            continue
        for leaf in source.get("passages") or []:
            hits = 0
            for word in TOKEN.findall(leaf.get("text") or ""):
                found = seen.get(word)
                if found is None:
                    found = seen[word] = test({"n": norm(word)})
                hits += found
            if hits:
                key, label = split_of(scope, source, leaf.get("parent_refs") or [])
                counts.setdefault(key, [label, 0])[1] += hits
    rows = [(key, label, n, sizes.get(key) or 0) for key, (label, n) in counts.items()]
    if len(rows) > SPLIT and not single:
        rows.sort(key=lambda row: -row[2])
        rest = rows[SPLIT - 1:]
        rows = rows[:SPLIT - 1] + [("*", "\u2026", sum(row[2] for row in rest), sum(row[3] for row in rest))]
    elif len(rows) > SPLIT * 2:
        size = -(-len(rows) // SPLIT)
        rows = [(group[0][0], f"{group[0][1]} \u2013 {group[-1][1]}", sum(row[2] for row in group), sum(row[3] for row in group))
                for group in (rows[at:at + size] for at in range(0, len(rows), size))]
    return rows


def spread_name(scope: str, mode: str, q: str) -> str:
    return tasks.named("spread", config.CHUNKS_INDEX, scope, mode, norm(q), generation(), "sizes")


def spread_now(name: str, scope: str, mode: str, q: str) -> dict:
    rows = spread(scope, mode, q)
    found = {"dist": [row[2] for row in rows], "sizes": [row[3] for row in rows],
             "sections": [{"key": row[0], "label": row[1], "short": row[1]} for row in rows]}
    tasks.write(name, {"value": found, "created": time.time()})
    return found


def spread_of(scope: str, mode: str, q: str) -> dict:
    name = spread_name(scope, mode, q)
    found = tasks.read(name)
    if found and found.get("failed"):
        return {"dist": [], "sections": []}
    if found:
        return found["value"]
    chunks = indexer.client().count(index=config.CHUNKS_INDEX, body={"query": spread_query(scope, mode, q)})["count"]
    if chunks <= SPREAD_LIVE_CHUNKS:
        with counts.lock_for(name):
            found = tasks.read(name)
            return found["value"] if found and not found.get("failed") else spread_now(name, scope, mode, q)
    if chunks > SPREAD_MAX_CHUNKS and not single_scope(scope):
        return {"dist": [], "sections": []}
    tasks.start(name, "spread", urlencode({"scope": scope, "mode": mode, "q": q}))
    return {"spread": "pending"}


def scope_langs(scope: str) -> Optional[set]:
    urns = scope_texts([scope]) if scope else None
    if urns is None:
        return None
    found = shape().text_langs
    return {found.get(urn) or "" for urn in urns}


@blueprint.get("/stats/")
def stats_route():
    scope = (request.args.get("scope") or "").strip()
    mode = "lemma" if request.args.get("mode") == "lemma" else "token"
    q = (request.args.get("q") or "").strip()
    try:
        found = counts.stats(scope)
        if found.get("pending"):
            return jsonify({"scope": scope, "pending": True, "words": found.get("words") or 0}), 202
        if found.get("failed"):
            return jsonify({"message": f"the statistics are not available: {found['failed']}"}), 503
        out = {
            "scope": scope, "tokens": found["tokens"], "forms": found["forms"], "lemmas": found["lemmas"],
            "chunks": found["chunks"], "texts": found["texts"], "lemmatised": round(found["tagged"] / found["chunks"], 3) if found["chunks"] else 0,
            "lemmaTop": found["lemmaTop"], "tokenTop": found["tokenTop"], "stale": bool(found.get("stale")),
        }
        stop = stopwords.applied_for(scope_langs(scope))
        out["stopwords"] = len(stop)
        if stop and request.args.get("stop") != "0":
            out.update(counts.unstopped(found, counts.stop_keys(stop), TOP))
        if q:
            look = counts.lookup(found["name"], mode, q, found["tokens"])
            if look["found"]:
                look.update(spread_of(scope, mode, q))
            out["lookup"] = look
    except Exception as error:
        return failed(error)
    return unsure(jsonify(out), (out.get("lookup") or {}).get("spread") == "pending")


@blueprint.get("/stats/scopes/")
def stats_scopes_route():
    scope = (request.args.get("scope") or "").strip()
    kind, _, identifier = scope.partition(":")
    snap = hierarchy.snapshot()
    key = snap.by_identifier.get(identifier)
    if key is None:
        return jsonify({"items": []})
    node = snap.nodes[key]
    items = [{"kind": "work" if node.resource else "collection", "id": node.identifier, "label": node.title, "depth": 0}]
    for item in reversed(ancestors(identifier)[-3:]):
        if item["label"] != node.title:
            items.append({"kind": "collection", "id": item["id"], "label": item["label"], "depth": 0})
    if not node.resource:
        live = live_texts()
        kids = []
        for child in snap.children.get(key, []):
            other = snap.nodes[child]
            if other.resource and other.identifier not in live:
                continue
            below = hierarchy.descendants(other.identifier)
            size = 1 if other.resource else len(below[1] & live) if below else 0
            if size:
                kids.append((-size, other.title, other))
        for _, _, other in sorted(kids)[:8]:
            items.append({"kind": "work" if other.resource else "collection", "id": other.identifier, "label": other.title, "depth": 1})
    return jsonify({"items": items})


@blueprint.get("/lemmatisation/")
def lemmatisation_route():
    counts, langs = Counter(), {}
    for tagged, lang in db.session.execute(select(Text.tagged, Text.lang).where(Text.state.isnot(None), Text.tagged.isnot(None))):
        for sig in tagged or []:
            counts[sig] += 1
            langs.setdefault(sig, Counter())[lang or ""] += 1
    keep = ("model", "base", "backend", "title", "lang", "authors", "link", "engines", "packages", "outputs", "quantize", "first", "last")
    runs = [{"id": item["id"], **{key: item[key] for key in keep if key in item}, "texts": counts[item["id"]],
             "langs": [lang for lang, _ in langs[item["id"]].most_common() if lang]} for item in taggers.runs(list(counts))]
    runs.sort(key=lambda item: (item.get("lang") or "", -item["texts"]))
    known = {item["name"]: item for item in taggers.catalogue()}
    chosen = {lang: {"model": name, "label": (known.get(name) or {}).get("label") or name, "version": (known.get(name) or {}).get("version") or ""}
              for lang, name in sorted(taggers.chosen().items())}
    return jsonify({"runs": runs, "chosen": chosen})
