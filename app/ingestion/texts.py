import re
import unicodedata
from typing import Dict, Iterator, List, Optional

from dapytains.app.database import db
from flask import Blueprint, jsonify, request
from sqlalchemy import select

from ..search_routes import hierarchy
from ..search_routes.text import fold
from . import config, indexer
from .models import NodeSource, Text

blueprint = Blueprint("texts", __name__, url_prefix="/texts")

LETTER = r"[^\W\d_]"
MARK = "̀-ͯ҃-҉᪰-᫿᷀-᷿⃐-⃿︠-︯"
APOSTROPHES = "᾽’ʼ'᾿"
TOKEN = re.compile(rf"(?:{LETTER}|[{MARK}])(?:{LETTER}|[{MARK}]|[{APOSTROPHES}])*")
WINDOW = 10000
SOURCE = ["text_urn", "text_title", "lang", "corpus", "author.id", "author.name", "author.date",
          "work.urn", "work.title", "work.date", "edition.title", "chunk.start", "chunk.end", "chunk.index", "chunk.of"]
MODES = ("form", "lemma", "phrase")


def norm(value: str) -> str:
    value = unicodedata.normalize("NFD", value or "")
    value = re.sub("[̀-ͯͅ]", "", value)
    value = re.sub(f"[{APOSTROPHES}]", "'", value)
    return value.lower().replace("ς", "σ")


def tokens(text: str, ref: str) -> List[dict]:
    return [{"t": match.group(0), "n": norm(match.group(0)), "u": ref} for match in TOKEN.finditer(text or "")]


def term_test(term: str, lemma: bool = False):
    wanted = norm(term)
    if lemma:
        return lambda token: token.get("l") == wanted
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


def describe(source: dict) -> dict:
    author, work, chunk = source.get("author") or {}, source.get("work") or {}, source.get("chunk") or {}
    return {
        "text": source.get("text_urn"), "title": source.get("text_title") or work.get("title") or source.get("text_urn"),
        "lang": source.get("lang") or "", "corpus": source.get("corpus"),
        "author": {"id": author.get("id"), "name": author.get("name") or "", "date": author.get("date")},
        "work": {"urn": work.get("urn"), "title": work.get("title") or "", "date": work.get("date")},
        "edition": (source.get("edition") or {}).get("title") or "",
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


@blueprint.get("/search/")
def search_route():
    q = (request.args.get("q") or "").strip()
    kind = request.args.get("kind", "all")
    page = max(1, request.args.get("page", 1, type=int))
    size = min(50, max(1, request.args.get("size", 10, type=int)))
    out = {"q": q, "kind": kind, "page": page, "size": size, "total": 0, "works": 0, "passages": 0, "items": []}
    if not q:
        return jsonify(out)
    offset = (page - 1) * size
    if offset + size > WINDOW:
        return jsonify({"message": "this page is too far, narrow the search"}), 400
    es, flt = indexer.client(), filters()
    try:
        works = []
        if kind != "passage":
            found = es.search(index=config.CHUNKS_INDEX, body={
                "query": {"bool": {"must": [works_query(q)], "filter": flt}}, "collapse": {"field": "text_urn"},
                "from": offset, "size": size, "_source": SOURCE, "track_total_hits": False,
                "aggs": {"texts": {"cardinality": {"field": "text_urn"}}}})
            out["works"] = found["aggregations"]["texts"]["value"]
            works = [{"type": "work", **describe(hit["_source"])} for hit in found["hits"]["hits"]]
        out["items"] = works
        if kind != "work" and len(works) < size:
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
        elif kind != "work":
            found = es.search(index=config.CHUNKS_INDEX, body={
                "query": {"bool": {"must": [passages_query(q, 0)], "filter": flt}}, "size": 0, "track_total_hits": True})
            out["passages"] = found["hits"]["total"]["value"]
    except Exception as error:
        return failed(error)
    out["total"] = out["works"] + out["passages"]
    return jsonify(out)


def candidates(terms: List[str], mode: str) -> dict:
    if mode == "lemma":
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
        out = []
        for item in source.get("annotations") or []:
            if re.search(r"\w", item.get("form") or ""):
                out.append({"t": item["form"], "n": norm(item["form"]), "l": norm(item.get("lemma") or ""), "u": item.get("ref") or ""})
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


@blueprint.get("/concordance/")
def concordance_route():
    q = (request.args.get("q") or "").strip()
    mode = request.args.get("mode", "form")
    mode = mode if mode in MODES else "form"
    width = min(30, max(1, request.args.get("width", 6, type=int)))
    limit = min(5000, max(1, request.args.get("limit", 500, type=int)))
    out = {"q": q, "mode": mode, "width": width, "total": 0, "texts": 0, "chunks": 0, "complete": True, "hits": []}
    terms = q.split()
    if not terms:
        return jsonify(out)
    lemma = mode == "lemma"
    tests = [term_test(term, lemma) for term in terms]
    fields = SOURCE + (["annotations"] if lemma else ["passages.ref", "passages.text"])
    body = {"query": {"bool": {"must": [candidates(terms, mode)], "filter": filters()}}, "_source": fields, "track_total_hits": True}
    es, texts = indexer.client(), set()
    try:
        for hit in scroll(es, body):
            source = hit["_source"]
            out["chunks"] += 1
            stream = chunk_stream(source, lemma)
            info = describe(source)
            for at in range(0, len(stream) - len(tests) + 1):
                if not all(test(stream[at + step]) for step, test in enumerate(tests)):
                    continue
                end = at + len(tests)
                if len(out["hits"]) >= limit:
                    out["complete"] = False
                    break
                texts.add(info["text"])
                strip = lambda items: [{"t": item["t"], "u": item["u"]} for item in items]
                out["hits"].append({
                    "text": info["text"], "title": info["title"], "work": info["work"], "author": info["author"],
                    "lang": info["lang"], "ref": stream[at]["u"], "pos": (info["chunk"]["index"] or 0) * 100000 + at,
                    "left": strip(stream[max(0, at - width):at]), "kw": strip(stream[at:end]), "right": strip(stream[end:end + width]),
                })
            if not out["complete"]:
                break
    except Exception as error:
        return failed(error)
    out["total"], out["texts"] = len(out["hits"]), len(texts)
    return jsonify(out)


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


def scope_item(snap, parents: Dict[int, List[int]], key: int, live: set) -> dict:
    node = snap.nodes[key]
    item = {"type": "edition" if node.resource else "collection", "id": node.identifier, "label": node.title,
            "path": path_of(snap, parents, key)[-2:]}
    if not node.resource:
        below = hierarchy.descendants(node.identifier)
        item["count"] = len(below[1] & live) if below else 0
    return item


@blueprint.get("/scopes/")
def scopes_route():
    q = fold(request.args.get("q") or "").strip()
    types = [item for item in (request.args.get("types") or "collection,edition").split(",") if item]
    limit = min(30, max(1, request.args.get("limit", 8, type=int)))
    snap, mine, live = hierarchy.snapshot(), ingested(), live_texts()
    found: Dict[str, list] = {"collection": [], "edition": []}
    for key, node in snap.nodes.items():
        kind = "edition" if node.resource else "collection"
        if kind not in types or node.identifier == config.ROOT_ID:
            continue
        if node.resource and node.identifier not in live or not node.resource and key not in mine:
            continue
        title = fold(node.title)
        if q and q not in node.search_text and q not in fold(node.identifier):
            continue
        rank = 0 if title.startswith(q) else 1 if q in title else 2
        found[kind].append((rank, title, key))
    items, parents = [], parents_of(snap)
    for kind in ("collection", "edition"):
        for _, _, key in sorted(found[kind])[:limit]:
            items.append(scope_item(snap, parents, key, live))
    return jsonify({"items": items})


@blueprint.get("/scopes/<kind>/<path:identifier>")
def scope_route(kind, identifier):
    snap = hierarchy.snapshot()
    key = snap.by_identifier.get(identifier)
    if key is None or (kind == "edition") != snap.nodes[key].resource:
        return jsonify({"message": "unknown scope"}), 404
    return jsonify(scope_item(snap, parents_of(snap), key, live_texts()))
