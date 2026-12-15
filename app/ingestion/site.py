from collections import Counter
from datetime import datetime, timezone
from html import escape
from typing import List, Optional

from dapytains.app.database import db
from flask import Blueprint, Response, jsonify, request

from ..search_routes import hierarchy
from . import assets, changes, config, counts, styles
from .models import Corpus, SiteEntry
from .routes import admin, message
from .texts import ORDER, parents_of, path_of, shape

blueprint = Blueprint("site", __name__, url_prefix="/site")
SECTIONS = ("languages", "collections", "news")
GROUPS = ("corpus", "collection", "group")
MAX_NEWS = 500


def entry(key: str, fallback):
    row = db.session.get(SiteEntry, key)
    return row.value if row is not None and row.value is not None else fallback


def keep(key: str, value) -> None:
    row = db.session.get(SiteEntry, key) or SiteEntry(key=key)
    row.value, row.user = value, changes.actor()[1]
    db.session.add(row)
    db.session.commit()


def item(snap, found, parents, key: int) -> dict:
    node = snap.nodes[key]
    return {"id": node.identifier, "label": node.title, "kind": found.kinds.get(key, "collection"), "description": node.description or "",
            "path": path_of(snap, parents, key)[-2:], "count": len(found.below.get(key, ())),
            "langs": [{"id": lang, "texts": count} for lang, count in found.langs.get(key, Counter()).most_common(4) if lang]}


def picked(ids: List[str]) -> List[dict]:
    found = shape()
    snap = found.snap
    parents, out = parents_of(snap), []
    for identifier in ids:
        key = snap.by_identifier.get(identifier)
        if key is not None and not snap.nodes[key].resource and found.below.get(key):
            out.append(item(snap, found, parents, key))
    return out


def biggest(kinds, size: int) -> List[str]:
    found = shape()
    snap = found.snap
    keys = [key for key, kind in found.kinds.items() if kind in kinds and found.below.get(key) and snap.nodes[key].identifier != config.ROOT_ID]
    keys.sort(key=lambda key: (-len(found.below[key]), snap.nodes[key].title.lower()))
    return [snap.nodes[key].identifier for key in keys[:size]]


def settings() -> dict:
    saved = entry("home", {})
    return {
        "featured": saved.get("featured") if isinstance(saved.get("featured"), list) else biggest(GROUPS, 3),
        "quick": saved.get("quick") if isinstance(saved.get("quick"), list) else biggest(("author",), 4),
        "sections": {name: bool((saved.get("sections") or {}).get(name, True)) for name in SECTIONS},
        "saved": bool(saved),
    }


def summary() -> dict:
    found = shape()
    snap = found.snap
    kinds = Counter(kind for key, kind in found.kinds.items() if found.below.get(key) and snap.nodes[key].identifier != config.ROOT_ID)
    langs = Counter(lang for lang in found.text_langs.values() if lang)
    return {"texts": len(found.text_langs), "authors": kinds["author"], "works": kinds["work"], "languages": len(langs),
            "corpora": Corpus.query.count(), "tokens": counts.tokens_of(found.text_langs, counts.census()),
            "langs": [{"id": lang, "texts": count} for lang, count in langs.most_common()]}


def top_level() -> List[dict]:
    found = shape()
    snap = found.snap
    root = snap.by_identifier.get(config.ROOT_ID)
    keys = [key for key in snap.children.get(root, []) if key in snap.nodes and not snap.nodes[key].resource and found.below.get(key)]
    keys.sort(key=lambda key: (ORDER.get(found.kinds.get(key), 9), snap.nodes[key].title.lower()))
    return [{"id": snap.nodes[key].identifier, "label": snap.nodes[key].title, "kind": found.kinds.get(key, "collection"),
             "count": len(found.below[key])} for key in keys]


def stamp(value: Optional[str]) -> Optional[datetime]:
    try:
        found = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    return found if found.tzinfo else found.replace(tzinfo=timezone.utc)


def live(item: dict, moment: datetime) -> bool:
    if item.get("status") == "draft":
        return False
    when = stamp(item.get("publishAt"))
    return when is None or when <= moment


def newest(items: List[dict]) -> List[dict]:
    return sorted(items, key=lambda item: (str(item.get("publishAt") or item.get("date") or ""), item.get("id") or 0), reverse=True)


NEWS_TAGS = {"p", "br", "b", "strong", "i", "em", "u", "s", "a", "ul", "ol", "li", "h2", "h3", "h4", "blockquote", "code", "pre",
             "hr", "img", "figure", "figcaption", "sub", "sup", "small", "span"}
NEWS_ATTRIBUTES = {"href", "src", "alt", "title", "lang", "dir", "width", "height"}


def as_html(parts) -> str:
    if isinstance(parts, list):
        return "".join(f"<p>{escape(str(part))}</p>" for part in parts if str(part).strip())
    return styles.clean(str(parts or ""), NEWS_TAGS, NEWS_ATTRIBUTES)


def with_html(item: dict) -> dict:
    body = item.get("body") if isinstance(item.get("body"), dict) else {}
    return {**item, "body": {lang: as_html(parts) for lang, parts in body.items()}}


def published() -> List[dict]:
    moment = datetime.now(timezone.utc)
    return newest([with_html(item) for item in entry("news", []) if live(item, moment)])


def texts(value) -> dict:
    return {str(lang)[:8]: str(text)[:20000] for lang, text in (value or {}).items()} if isinstance(value, dict) else {}


def clean_news(items) -> List[dict]:
    if not isinstance(items, list) or len(items) > MAX_NEWS:
        raise ValueError("the news must be a list")
    out, seen = [], set()
    for raw in items:
        if not isinstance(raw, dict) or not isinstance(raw.get("id"), int) or raw["id"] in seen:
            raise ValueError("each news needs its own number")
        seen.add(raw["id"])
        body = raw.get("body") if isinstance(raw.get("body"), dict) else {}
        out.append({
            "id": raw["id"], "status": "draft" if raw.get("status") == "draft" else "published",
            "publishAt": str(raw.get("publishAt") or "")[:40], "date": str(raw.get("date") or "")[:10],
            "tag": texts(raw.get("tag")), "title": texts(raw.get("title")), "summary": texts(raw.get("summary")),
            "body": {str(lang)[:8]: as_html(parts if isinstance(parts, list) else str(parts)[:100000]) for lang, parts in body.items()
                     if isinstance(parts, (list, str))},
        })
    return out


@blueprint.get("/home")
def home_route():
    found, total = settings(), summary()
    response = jsonify({
        "summary": total, "featured": picked(found["featured"]), "quick": picked(found["quick"]), "sections": found["sections"],
        "collections": top_level(), "news": published()[:4],
    })
    if total["tokens"] is None:
        response.headers["Cache-Control"] = "no-cache"
    return response


@blueprint.get("/home/edit")
@admin
def home_edit_route():
    found = settings()
    return jsonify({**found, "items": {node["id"]: node for node in picked(found["featured"] + found["quick"])}})


@blueprint.put("/home")
@admin
def save_home_route():
    data = request.get_json(silent=True) or {}
    snap, out = hierarchy.snapshot(), {}
    for name in ("featured", "quick"):
        ids = [str(value) for value in data.get(name) or [] if value]
        unknown = [value for value in ids if value not in snap.by_identifier]
        if unknown:
            return message(f"unknown collection: {unknown[0]}", 400)
        out[name] = list(dict.fromkeys(ids))[:24]
    out["sections"] = {name: bool((data.get("sections") or {}).get(name, True)) for name in SECTIONS}
    keep("home", out)
    return home_edit_route()


@blueprint.get("/news")
def news_route():
    return jsonify({"items": published()})


@blueprint.get("/news/edit")
@admin
def news_edit_route():
    return jsonify({"items": newest([with_html(item) for item in entry("news", [])])})


@blueprint.put("/news")
@admin
def save_news_route():
    try:
        items = clean_news((request.get_json(silent=True) or {}).get("items"))
    except ValueError as error:
        return message(str(error), 400)
    keep("news", items)
    return jsonify({"items": newest(items)})


def fresh(response, asked: Optional[str] = None, current: str = ""):
    response.headers["Cache-Control"] = "public, max-age=31536000, immutable" if current and asked == current else "no-cache"
    response.add_etag()
    return response.make_conditional(request)


@blueprint.get("/reader")
def reader_route():
    return fresh(jsonify({"css": assets.version("css"), "xsl": assets.version("html"), "conventions": assets.public("legend")}))


@blueprint.get("/reader.css")
def reader_css_route():
    return fresh(Response(assets.public("css"), mimetype="text/css"), request.args.get("v"), assets.version("css"))
