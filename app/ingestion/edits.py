import csv
import io
from typing import Dict, Iterable, List, Optional, Tuple

from dapytains.app.database import Collection, db, parent_child_association
from sqlalchemy import and_, delete, insert, select

from ..search_routes.text import fold
from . import catalog, config
from .models import Corpus, Edit, LinkSource, NodeSource, ParentEdit, Text, Title

HEAD = {"id": ("id", "identifier", "node"), "field": ("field", "champ", "property"),
        "language": ("language", "lang", "langue"), "value": ("value", "valeur")}
NAMES = {"title": "title", "titre": "title", "description": "description"}


class EditError(Exception):
    pass


def find(identifier: str) -> Collection:
    collection = Collection.query.filter_by(identifier=identifier).first()
    if collection is None:
        raise EditError(f"unknown collection: {identifier}")
    return collection


def listed(value) -> List[dict]:
    items = value if isinstance(value, list) else [value] if value else []
    out = []
    for item in items:
        if isinstance(item, dict):
            out.append({"value": str(item.get("value") or ""), "lang": item.get("lang") or item.get("language") or None})
        elif item is not None:
            out.append({"value": str(item), "lang": None})
    return out


def stored(items: Iterable[dict]) -> list:
    out = []
    for item in items or []:
        text = " ".join(str((item or {}).get("value") or "").split())
        lang = ((item or {}).get("lang") or "").strip() or None
        if text:
            out.append({"lang": lang, "value": text} if lang else text)
    return out


def fields_of(data: Optional[dict]) -> Optional[dict]:
    if data is None:
        return None
    out = {"title": data.get("title") or "", "description": data.get("description") or None}
    for kind, group in catalog.GROUPS.items():
        for term, value in sorted((data.get(group) or {}).items()):
            out[f"{kind}:{term}"] = listed(value)
    return out


def field_name(name: str) -> str:
    raw = (name or "").strip()
    name = NAMES.get(raw.lower(), raw)
    if ":" not in name and name not in ("title", "description"):
        name = f"dc:{name}"
    if not catalog.FIELD.match(name):
        raise EditError(f"unknown field: {raw}")
    return name


def clean_value(name: str, value):
    if name == "title":
        text = " ".join(str(value or "").split())
        if not text:
            raise EditError("the title cannot be empty")
        return text, False
    if name == "description":
        text = str(value or "").strip()
        return (text or None), not text
    items = stored(value if isinstance(value, list) else listed(value))
    return items, not items


def sources_of(collection: Collection) -> List[dict]:
    rows = db.session.execute(
        select(Corpus.name, NodeSource.data).join(Corpus, Corpus.id == NodeSource.corpus_id)
        .where(NodeSource.collection_id == collection.id).order_by(Corpus.rank, Corpus.id))
    return [{"corpus": name, "fields": fields_of(data)} for name, data in rows]


def parents_of(collection: Collection) -> Tuple[List[dict], List[dict]]:
    links: Dict[int, List[str]] = {}
    for parent_id, name in db.session.execute(
            select(LinkSource.parent_id, Corpus.name).join(Corpus, Corpus.id == LinkSource.corpus_id)
            .where(LinkSource.child_id == collection.id).order_by(Corpus.rank)):
        links.setdefault(parent_id, []).append(name)
    moves = {edit.parent_id: edit.keep for edit in ParentEdit.query.filter_by(child_id=collection.id)}
    live = set(db.session.scalars(select(parent_child_association.c.parent_id)
                                  .where(parent_child_association.c.child_id == collection.id)))
    nodes = {item.id: item for item in Collection.query.filter(Collection.id.in_(live | set(moves) | set(links)))}

    def item(key: int) -> dict:
        node = nodes[key]
        return {"identifier": node.identifier, "title": node.title, "from": links.get(key, []), "admin": bool(moves.get(key))}

    kept = [item(key) for key in sorted(live, key=lambda key: nodes[key].title or "") if key in nodes]
    removed = [item(key) for key, keep in moves.items() if keep is False and key in nodes]
    return kept, removed


def live_count(collection_ids: set) -> int:
    names = []
    for batch in catalog.batches(collection_ids):
        names += list(db.session.scalars(select(Collection.identifier).where(
            Collection.id.in_(batch), Collection.resource.is_(True))))
    count = 0
    for batch in catalog.batches(names):
        count += Text.query.filter(Text.identifier.in_(batch), Text.state.isnot(None)).count()
    return count


def detail(identifier: str) -> dict:
    collection = find(identifier)
    current = fields_of(catalog.current_data(collection))
    sources = sources_of(collection)
    edits = {edit.field: edit for edit in Edit.query.filter_by(collection_id=collection.id)}
    base = sources[0]["fields"] if sources else None
    if base is None and edits:
        original = catalog.current_data(collection)
        for edit in edits.values():
            catalog.set_field(original, edit.field, edit.original, edit.original is None)
        base = fields_of(original)
    kept, removed = parents_of(collection)
    own = Text.query.filter(Text.identifier == collection.identifier, Text.state.isnot(None)).first()
    out = {
        "identifier": collection.identifier, "resource": bool(collection.resource), "title": collection.title,
        "root": collection.identifier == config.ROOT_ID, "fields": current, "file": base, "sources": sources,
        "edits": {name: {"cleared": edit.cleared, "updated": edit.updated.isoformat() if edit.updated else None,
                         "same_as_file": bool(sources) and (base or {}).get(name) == current.get(name)}
                  for name, edit in sorted(edits.items())},
        "parents": kept, "removed_parents": removed, "children": collection.total_children,
        "texts": live_count(catalog.descendants([collection.id])),
    }
    if own is not None:
        out["text"] = {"lang": own.lang, "chunks": len(own.chunks or []), "status": own.status}
    names = [source["fields"]["title"] for source in sources if source["fields"] and source["fields"].get("title")]
    if len(set(names)) > 1:
        chosen = db.session.get(Title, collection.id)
        out["names"] = {"default": names[0], "picked": chosen.title if chosen is not None else None,
                        "from": [{"corpus": source["corpus"], "title": source["fields"]["title"]} for source in sources]}
    return out


def save(identifier: str, fields: Optional[dict] = None, drop: Iterable[str] = ()) -> Collection:
    collection = find(identifier)
    has_source = NodeSource.query.filter_by(collection_id=collection.id).first() is not None
    current = catalog.current_data(collection)
    for raw, value in (fields or {}).items():
        name = field_name(raw)
        value, cleared = clean_value(name, value)
        row = db.session.get(Edit, (collection.id, name))
        if row is None:
            row = Edit(collection_id=collection.id, field=name, original=catalog.get_field(current, name))
            db.session.add(row)
        row.value, row.cleared = (None if cleared else value), cleared
    for raw in drop:
        name = field_name(raw)
        row = db.session.get(Edit, (collection.id, name))
        if row is None:
            continue
        if not has_source:
            data = catalog.current_data(collection)
            catalog.set_field(data, name, row.original, row.original is None)
            for key, value in data.items():
                setattr(collection, key, value)
        db.session.delete(row)
    db.session.flush()
    catalog.resolve([collection.id])
    return collection


def link(parent_id: int, child_id: int, present: bool) -> None:
    pair = and_(parent_child_association.c.parent_id == parent_id, parent_child_association.c.child_id == child_id)
    there = db.session.execute(select(parent_child_association.c.parent_id).where(pair)).first() is not None
    if present and not there:
        db.session.execute(insert(parent_child_association).values(parent_id=parent_id, child_id=child_id))
    elif not present and there:
        db.session.execute(delete(parent_child_association).where(pair))


def move(identifier: str, add: Iterable[str] = (), remove: Iterable[str] = (), reset: Iterable[str] = ()) -> Collection:
    child = find(identifier)
    if child.identifier == config.ROOT_ID:
        raise EditError("the site root has no parent")
    below = catalog.descendants([child.id])
    for other in add:
        parent = find(other)
        if parent.resource:
            raise EditError(f"{parent.identifier} is a text, it cannot hold anything")
        if parent.id == child.id or parent.id in below:
            raise EditError(f"{parent.identifier} is inside {child.identifier}, that would make a loop")
        row = db.session.get(ParentEdit, (child.id, parent.id))
        if row is None:
            db.session.add(ParentEdit(child_id=child.id, parent_id=parent.id, keep=True))
        else:
            row.keep = True
        link(parent.id, child.id, True)
    for other in remove:
        parent = find(other)
        from_files = LinkSource.query.filter_by(parent_id=parent.id, child_id=child.id).first() is not None
        row = db.session.get(ParentEdit, (child.id, parent.id))
        if from_files:
            if row is None:
                db.session.add(ParentEdit(child_id=child.id, parent_id=parent.id, keep=False))
            else:
                row.keep = False
        elif row is not None:
            db.session.delete(row)
        link(parent.id, child.id, False)
    for other in reset:
        parent = find(other)
        row = db.session.get(ParentEdit, (child.id, parent.id))
        if row is not None:
            db.session.delete(row)
        from_files = LinkSource.query.filter_by(parent_id=parent.id, child_id=child.id).first() is not None
        link(parent.id, child.id, from_files)
    db.session.flush()
    if not child.total_parents:
        raise EditError(f"{child.identifier} needs at least one parent")
    catalog.count_children()
    return child


def search(q: str = "", kind: str = "", page: int = 1, size: int = 20) -> dict:
    wanted = fold(q).strip()
    edited = set(db.session.scalars(select(Edit.collection_id).distinct()))
    edited |= set(db.session.scalars(select(ParentEdit.child_id).distinct()))
    rows = db.session.execute(select(Collection.id, Collection.identifier, Collection.title, Collection.resource)).all()
    found = []
    for key, identifier, title, resource in rows:
        if kind == "collection" and resource or kind == "resource" and not resource:
            continue
        if kind == "edited" and key not in edited:
            continue
        hay = fold(f"{title or ''} {identifier}")
        if wanted and wanted not in hay:
            continue
        rank = 0 if fold(title or "").startswith(wanted) else 1 if wanted in fold(title or "") else 2
        found.append((rank, fold(title or ""), key, identifier, title, bool(resource)))
    found.sort()
    total = len(found)
    start = (max(1, page) - 1) * size
    return {"total": total, "page": page, "size": size, "items": [
        {"identifier": identifier, "title": title, "resource": resource, "edited": key in edited}
        for _, _, key, identifier, title, resource in found[start:start + size]]}


def export(root: Optional[str] = None) -> str:
    query = Collection.query.order_by(Collection.identifier)
    if root:
        top = find(root)
        keep = catalog.descendants([top.id]) | {top.id}
        query = query.filter(Collection.id.in_(keep))
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\r\n")
    writer.writerow(["id", "field", "language", "value"])
    for collection in query:
        fields = fields_of(catalog.current_data(collection))
        writer.writerow([collection.identifier, "title", "", fields["title"]])
        if fields["description"]:
            writer.writerow([collection.identifier, "description", "", fields["description"]])
        for name, items in fields.items():
            if name in ("title", "description"):
                continue
            for item in items:
                writer.writerow([collection.identifier, name, item["lang"] or "", item["value"]])
    return "﻿" + out.getvalue()


def read_csv(text: str) -> List[Tuple[int, List[str]]]:
    text = text.lstrip("﻿")
    first = text.split("\n", 1)[0]
    delimiter = max((",", ";", "\t"), key=first.count)
    rows = []
    for number, cells in enumerate(csv.reader(io.StringIO(text), delimiter=delimiter), 1):
        if any(cell.strip() for cell in cells):
            rows.append((number, cells))
    return rows


def plan(text: str) -> dict:
    rows = read_csv(text)
    counts = {"add": 0, "update": 0, "remove": 0, "same": 0, "error": 0}
    out = {"items": [], "counts": counts, "changes": {}}
    if not rows:
        out["error"] = "the file is empty"
        return out
    head = [cell.strip().lower() for cell in rows[0][1]]
    column = {key: next((i for i, name in enumerate(head) if name in names), -1) for key, names in HEAD.items()}
    if min(column["id"], column["field"], column["value"]) < 0:
        out["error"] = "the first line must name the columns id, field, language, value"
        return out
    pending: Dict[str, Dict[str, object]] = {}
    nodes: Dict[str, Optional[dict]] = {}
    for number, cells in rows[1:]:
        def cell(key: str) -> str:
            at = column[key]
            return cells[at].strip() if 0 <= at < len(cells) else ""

        identifier, lang, value = cell("id"), cell("language") or None, cell("value")
        item = {"line": number, "id": identifier, "field": cell("field"), "lang": lang, "value": value}

        def fail(reason: str) -> None:
            counts["error"] += 1
            out["items"].append({**item, "action": "error", "error": reason})

        if identifier not in nodes:
            found = Collection.query.filter_by(identifier=identifier).first()
            nodes[identifier] = fields_of(catalog.current_data(found)) if found else None
        if nodes[identifier] is None:
            fail("unknown id")
            continue
        try:
            name = field_name(item["field"])
        except EditError as error:
            fail(str(error))
            continue
        item["field"] = name
        mine = pending.setdefault(identifier, {})
        before = mine[name] if name in mine else nodes[identifier].get(name)
        if name in ("title", "description"):
            if lang:
                fail("this field has no language")
                continue
            if name == "title" and not value:
                fail("the title cannot be empty")
                continue
            if (before or "") == value:
                action = "same"
            else:
                action = "update" if before else "add"
                if not value:
                    action = "remove"
                mine[name] = value or None
            counts[action] += 1
            out["items"].append({**item, "action": action, "old": before or ""})
            continue
        values = [dict(entry) for entry in (before or [])]
        same_lang = [entry for entry in values if (entry["lang"] or None) == lang]
        if not value:
            action = "remove" if same_lang else "same"
            if same_lang:
                mine[name] = [entry for entry in values if (entry["lang"] or None) != lang]
            old = " | ".join(entry["value"] for entry in same_lang)
        elif any(entry["value"] == value for entry in same_lang):
            action, old = "same", ""
        else:
            action, old = "add", ""
            mine[name] = values + [{"value": value, "lang": lang}]
        counts[action] += 1
        out["items"].append({**item, "action": action, "old": old})
    out["changes"] = {identifier: fields for identifier, fields in pending.items() if fields}
    return out


def apply(changes: Dict[str, dict]) -> List[str]:
    done = []
    for identifier, fields in changes.items():
        save(identifier, fields)
        done.append(identifier)
    return done


def overview(limit: int = 500) -> List[dict]:
    rows = {}
    for edit in Edit.query.order_by(Edit.updated.desc()).limit(limit):
        rows.setdefault(edit.collection_id, {"fields": [], "parents": 0})["fields"].append(edit.field)
    for edit in ParentEdit.query.limit(limit):
        rows.setdefault(edit.child_id, {"fields": [], "parents": 0})["parents"] += 1
    nodes = {item.id: item for item in Collection.query.filter(Collection.id.in_(list(rows)))}
    return [{"identifier": nodes[key].identifier, "title": nodes[key].title, **value}
            for key, value in rows.items() if key in nodes]
