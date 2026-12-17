import os
from collections import defaultdict
from datetime import datetime, timezone
from typing import Dict, List, Optional, Set
from urllib.parse import parse_qs, unquote, urlsplit

import requests
from flask import Blueprint, jsonify, request

from ..cache import DiskCache, disk_cache
from ..search_routes import hierarchy
from . import config
from .routes import admin, message
from .texts import parents_of, shape

blueprint = Blueprint("audience", __name__, url_prefix="/audience")
SHOWN = ("corpus", "collection", "group", "author")
LOG_LIMIT = 300


class AudienceError(Exception):
    pass


def settings() -> dict:
    return {"api": os.getenv("MATOMO_API", "").strip(), "token": os.getenv("MATOMO_TOKEN", "").strip(),
            "site": os.getenv("MATOMO_SITE", "1").strip() or "1", "host": os.getenv("MATOMO_HOST", "").strip()}


def ready() -> bool:
    found = settings()
    return bool(found["api"] and found["token"])


def store() -> DiskCache:
    return DiskCache(os.path.join(disk_cache.directory, "audience"), ttl=max(60, int(os.getenv("AUDIENCE_CACHE_SECONDS", "3600") or 3600)))


def empty(answer) -> bool:
    if isinstance(answer, dict):
        return all(not value for value in answer.values())
    return not answer


def ask(method: str, fresh: bool = False, **params) -> dict:
    found = settings()
    key = {"method": method, **params}
    kept = None if fresh else store().get("matomo", key)
    if kept is not None:
        return kept
    if not ready():
        raise AudienceError("matomo is not set up")
    data = {"module": "API", "method": method, "idSite": found["site"], "format": "JSON", "token_auth": found["token"], **params}
    headers = {"Host": found["host"]} if found["host"] else {}
    try:
        response = requests.post(found["api"].rstrip("/") + "/index.php", data=data, headers=headers, timeout=60)
        answer = response.json()
    except (requests.RequestException, ValueError) as error:
        raise AudienceError(f"matomo did not answer: {type(error).__name__}")
    if isinstance(answer, dict) and answer.get("result") == "error":
        raise AudienceError(f"matomo says: {answer.get('message') or 'error'}")
    kept = {"updated": datetime.now(timezone.utc).isoformat(timespec="seconds"), "data": answer}
    if not fresh and not empty(answer):
        store().set("matomo", key, kept)
    return kept


def pages(period: str, date: str) -> dict:
    return ask("Actions.getPageUrls", period=period, date=date, flat=1, filter_limit=-1)


def target(url: str) -> Optional[tuple]:
    parts = urlsplit(url or "")
    page = parts.path.rstrip("/").rsplit("/", 1)[-1].replace(".html", "")
    query = parse_qs(parts.query)
    if page == "catalogue":
        found = (query.get("collection") or query.get("author") or [""])[0]
        return ("node", found) if found else None
    if page == "reader" and query.get("text"):
        return "text", query["text"][0]
    return None


def key_of(snap, value: str) -> Optional[int]:
    last = value.rstrip("/").rsplit("/", 1)[-1]
    for found in (value, unquote(value), unquote(last)):
        if found in snap.by_identifier:
            return snap.by_identifier[found]
    return None


def lifted(snap, parents: Dict[int, List[int]], key: int, self_too: bool) -> Set[int]:
    out, todo = ({key} if self_too else set()), list(parents.get(key, []))
    while todo:
        item = todo.pop()
        if item in out or snap.nodes[item].identifier == config.ROOT_ID:
            continue
        out.add(item)
        todo += parents.get(item, [])
    return out


def counts(rows: list, snap, parents: Dict[int, List[int]]) -> Dict[int, list]:
    found: Dict[int, list] = defaultdict(lambda: [0, 0])
    for row in rows or []:
        hit = target(row.get("url") or "")
        key = key_of(snap, hit[1]) if hit else None
        if key is None:
            continue
        for item in lifted(snap, parents, key, hit[0] == "node"):
            found[item][0] += int(row.get("nb_visits") or 0)
            found[item][1] += int(row.get("nb_hits") or 0)
    return found


def order(snap, keys: Set[int]) -> List[dict]:
    kids: Dict[int, List[int]] = defaultdict(list)
    for parent, children in snap.children.items():
        kids[parent] = sorted(children, key=lambda child: snap.nodes[child].title.lower() if child in snap.nodes else "")
    root = snap.by_identifier.get(config.ROOT_ID)
    out, seen = [], set()

    def walk(key: int, depth: int) -> None:
        for child in kids.get(key, []):
            if child in seen or child not in keys:
                continue
            seen.add(child)
            out.append({"id": snap.nodes[child].identifier, "label": snap.nodes[child].title, "depth": depth})
            walk(child, depth + 1)

    if root is not None:
        walk(root, 0)
    for key in sorted(keys - seen):
        out.append({"id": snap.nodes[key].identifier, "label": snap.nodes[key].title, "depth": 0})
    return out


@blueprint.get("/")
@admin
def audience_route():
    unit = "month" if request.args.get("unit") == "month" else "day"
    count = min(60 if unit == "month" else 730, max(1, request.args.get("count", 30, type=int)))
    try:
        answer = pages(unit, f"last{count}")
    except AudienceError as error:
        return message(str(error), 503)
    snap, found = hierarchy.snapshot(), shape()
    parents = parents_of(snap)
    dates = sorted((answer["data"] or {}).keys()) if isinstance(answer["data"], dict) else []
    series: Dict[int, list] = {}
    for index, date in enumerate(dates):
        for key, (visits, views) in counts(answer["data"][date], snap, parents).items():
            if found.kinds.get(key) not in SHOWN:
                continue
            series.setdefault(key, [{"date": day, "visits": 0, "pageviews": 0} for day in dates])
            series[key][index]["visits"] += visits
            series[key][index]["pageviews"] += views
    return jsonify({"updated": answer["updated"], "refreshing": False, "unit": unit, "nodes": order(snap, set(series)),
                    "series": {snap.nodes[key].identifier: rows for key, rows in series.items()}})


@blueprint.get("/texts")
@admin
def audience_texts_route():
    identifier = (request.args.get("collection") or "").strip()
    days = min(730, max(1, request.args.get("days", 30, type=int)))
    limit = min(50, max(1, request.args.get("limit", 10, type=int)))
    below = hierarchy.descendants(identifier) if identifier else None
    if below is None:
        return message("unknown collection", 404)
    try:
        answer = pages("range", f"last{days}")
    except AudienceError as error:
        return message(str(error), 503)
    snap, visits = hierarchy.snapshot(), defaultdict(int)
    for row in answer["data"] or []:
        hit = target(row.get("url") or "")
        if hit and hit[0] == "text" and hit[1] in below[1]:
            visits[hit[1]] += int(row.get("nb_visits") or 0)
    top = sorted(visits.items(), key=lambda item: -item[1])[:limit]
    texts = []
    for text, number in top:
        key = snap.by_identifier.get(text)
        texts.append({"text": text, "title": snap.nodes[key].title if key is not None else text, "visits": number})
    return jsonify({"updated": answer["updated"], "refreshing": False, "texts": texts})


def logged(days: int) -> Optional[dict]:
    try:
        rows = ask("Live.getLastVisitsDetails", fresh=True, period="range", date=f"last{days}", filter_limit=LOG_LIMIT, showColumns="actionDetails")["data"]
    except AudienceError:
        return None
    rows = rows if isinstance(rows, list) else []
    views = [step for visit in rows for step in visit.get("actionDetails") or [] if step.get("type") == "action"]
    return {"visits": len(rows), "views": len(views), "pages": len({step.get("url") for step in views}), "more": len(rows) >= LOG_LIMIT}


def diagnose(days: int = 30) -> dict:
    found = settings()
    if not found["api"]:
        return {"problem": "api"}
    if not found["token"]:
        return {"problem": "token"}
    try:
        site = ask("SitesManager.getSiteFromId", fresh=True)["data"]
    except AudienceError as error:
        return {"problem": "site", "message": str(error), "site": found["site"]}
    out = {"site": {"id": found["site"], "name": (site or {}).get("name") if isinstance(site, dict) else None,
                    "url": (site or {}).get("main_url") if isinstance(site, dict) else None}}
    try:
        visits = ask("VisitsSummary.get", fresh=True, period="range", date=f"last{days}")["data"]
        rows = ask("Actions.getPageUrls", fresh=True, period="range", date=f"last{days}", flat=1, filter_limit=-1)["data"]
    except AudienceError as error:
        return {**out, "problem": "matomo", "message": str(error)}
    snap = hierarchy.snapshot()
    rows = rows if isinstance(rows, list) else []
    hits = [hit for hit in (target(row.get("url") or "") for row in rows) if hit and key_of(snap, hit[1]) is not None]
    log = logged(days)
    out.update({"visits": int((visits or {}).get("nb_visits") or 0) if isinstance(visits, dict) else 0,
                "pages": len(rows), "matched": len(hits), "days": days, "log": log,
                "examples": [row.get("url") or row.get("label") for row in rows[:3]]})
    if not out["visits"]:
        out["problem"] = "visits"
    elif log and log["pages"] > len(rows):
        out["problem"] = "archive"
    elif log and log["visits"] and not log["views"]:
        out["problem"] = "views"
    elif not hits:
        out["problem"] = "pages"
    return out


@blueprint.get("/status")
@admin
def audience_status_route():
    out = {"configured": ready(), "refreshing": False, "updated": None}
    if request.args.get("check"):
        out["check"] = diagnose()
    return jsonify(out)


@blueprint.post("/refresh")
@admin
def audience_refresh_route():
    store().clear()
    return jsonify({"refreshing": False}), 202
