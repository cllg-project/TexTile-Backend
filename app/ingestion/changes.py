import re
from typing import Dict, Iterable, List, Optional, Tuple

from dapytains.app.database import Collection, db, parent_child_association
from flask import has_request_context
from sqlalchemy import select

from . import catalog, config, edits, jobs
from .models import Change, Corpus, Edit, Job, NodeSource, ParentEdit, Text, now

IDENTIFIER = re.compile(r"^[^\s<>\"']+$")


def actor() -> Tuple[Optional[int], Optional[str]]:
    if not has_request_context():
        return None, None
    from ..accounts.auth import current_user

    user = current_user()
    return (user.id, user.name or user.email) if user else (None, None)


class Scope:
    def __init__(self):
        self.ids = dict(db.session.execute(select(Collection.identifier, Collection.id)).all())
        self.names = {key: identifier for identifier, key in self.ids.items()}
        self.children: Dict[int, List[int]] = {}
        for parent, child in db.session.execute(select(parent_child_association.c.parent_id, parent_child_association.c.child_id)):
            self.children.setdefault(parent, []).append(child)
        corpora = dict(db.session.execute(select(Corpus.id, Corpus.name)).all())
        self.owners: Dict[str, set] = {}
        for identifier, corpus_id in db.session.execute(select(Text.identifier, Text.corpus_id).where(Text.state.isnot(None))):
            self.owners.setdefault(identifier, set()).add(corpora.get(corpus_id))

    def corpora(self, identifier: str) -> List[str]:
        start = self.ids.get(identifier)
        if start is None:
            return []
        seen, stack, found = {start}, [start], set()
        while stack:
            key = stack.pop()
            found |= self.owners.get(self.names[key], set())
            for child in self.children.get(key, []):
                if child not in seen:
                    seen.add(child)
                    stack.append(child)
        return sorted(name for name in found if name)


def shown(name: str, value):
    if name in ("title", "description"):
        return value or None
    return edits.listed(value) if not isinstance(value, list) else [
        {"value": str(item.get("value") if isinstance(item, dict) else item), "lang": (item.get("lang") or None) if isinstance(item, dict) else None}
        for item in value]


def file_value(collection: Collection, name: str):
    sources = edits.sources_of(collection)
    if sources:
        return (sources[0]["fields"] or {}).get(name)
    row = db.session.get(Edit, (collection.id, name))
    if row is None:
        return None
    return shown(name, row.original) if name not in ("title", "description") else row.original


def pending(identifier: str, kind: str, field: Optional[str] = None, target: Optional[str] = None) -> Optional[Change]:
    query = Change.query.filter_by(node=identifier, kind=kind, status="pending")
    query = query.filter_by(field=field) if field else query.filter_by(target=target)
    return query.order_by(Change.id).first()


def new_change(kind: str, identifier: str, scope: Scope, source: str, **values) -> Change:
    user_id, user = actor()
    row = Change(kind=kind, node=identifier, status="pending", source=source, user_id=user_id, user=user,
                 corpora=scope.corpora(identifier), **values)
    db.session.add(row)
    return row


def stage(identifier: str, fields: Optional[dict] = None, drop: Iterable[str] = (), parents: Optional[dict] = None,
          source: str = "editor") -> List[Change]:
    collection = edits.find(identifier)
    current = edits.fields_of(catalog.current_data(collection))
    scope, out = Scope(), []
    for raw, value in (fields or {}).items():
        name = edits.field_name(raw)
        cleaned, cleared = edits.clean_value(name, value)
        after = shown(name, None if cleared else cleaned)
        row = pending(identifier, "field", field=name)
        if after == shown(name, current.get(name)):
            if row is not None:
                db.session.delete(row)
            continue
        if row is None:
            row = new_change("field", identifier, scope, source, field=name, before=current.get(name))
        row.value = {"value": after}
        out.append(row)
    for raw in drop:
        name = edits.field_name(raw)
        row = pending(identifier, "field", field=name)
        if db.session.get(Edit, (collection.id, name)) is None:
            if row is not None:
                db.session.delete(row)
            continue
        if row is None:
            row = new_change("field", identifier, scope, source, field=name, before=current.get(name))
        row.value = {"reset": True, "value": file_value(collection, name)}
        out.append(row)
    wanted = [(item, True) for item in (parents or {}).get("add") or []]
    wanted += [(item, False) for item in (parents or {}).get("remove") or []]
    wanted += [(item, None) for item in (parents or {}).get("reset") or []]
    if wanted and collection.identifier == config.ROOT_ID:
        raise edits.EditError("the site root has no parent")
    below = catalog.descendants([collection.id]) if wanted else set()
    for other, want in wanted:
        parent = edits.find(other)
        if want and parent.resource:
            raise edits.EditError(f"{parent.identifier} is a text, it cannot hold anything")
        if want and (parent.id == collection.id or parent.id in below):
            raise edits.EditError(f"{parent.identifier} is inside {collection.identifier}, that would make a loop")
        linked = db.session.execute(select(parent_child_association.c.parent_id).where(
            parent_child_association.c.parent_id == parent.id, parent_child_association.c.child_id == collection.id)).first() is not None
        moved = db.session.get(ParentEdit, (collection.id, parent.id)) is not None
        row = pending(identifier, "parent", target=parent.identifier)
        if (want is None and not moved) or (want is True and linked) or (want is False and not linked):
            if row is not None:
                db.session.delete(row)
            continue
        if row is None:
            row = new_change("parent", identifier, scope, source, target=parent.identifier, before={"linked": linked})
        row.value = {"want": want}
        out.append(row)
    db.session.flush()
    if wanted and not parents_after(collection):
        raise edits.EditError(f"{collection.identifier} needs at least one parent")
    return out


def parents_after(collection: Collection) -> List[str]:
    keys = set(db.session.scalars(select(parent_child_association.c.parent_id).where(parent_child_association.c.child_id == collection.id)))
    names = {key: identifier for key, identifier in db.session.execute(
        select(Collection.id, Collection.identifier).where(Collection.id.in_(keys)))} if keys else {}
    out = set(names.values())
    for row in Change.query.filter_by(node=collection.identifier, kind="parent", status="pending"):
        want = (row.value or {}).get("want")
        if want is True:
            out.add(row.target)
        elif want is False:
            out.discard(row.target)
    return sorted(out)


def overlay(identifier: str) -> dict:
    rows = Change.query.filter_by(node=identifier, status="pending").order_by(Change.id).all()
    incoming = Change.query.filter_by(target=identifier, kind="parent", status="pending").order_by(Change.id).all()
    names = {row.target for row in rows if row.target} | {row.node for row in incoming}
    titles = dict(db.session.execute(select(Collection.identifier, Collection.title).where(Collection.identifier.in_(names))).all()) if names else {}
    return {
        "fields": {row.field: {"id": row.id, **(row.value or {})} for row in rows if row.kind == "field"},
        "parents": [{"id": row.id, "identifier": row.target, "title": titles.get(row.target, row.target), "want": (row.value or {}).get("want")}
                    for row in rows if row.kind == "parent"],
        "members": [{"id": row.id, "identifier": row.node, "title": titles.get(row.node, row.node), "want": (row.value or {}).get("want")}
                    for row in incoming],
        "count": len(rows),
    }


def run_change(row: Change) -> None:
    value = row.value or {}
    if row.kind == "field":
        if value.get("reset"):
            edits.save(row.node, drop=[row.field])
        else:
            edits.save(row.node, {row.field: value.get("value")})
    elif row.kind == "parent":
        want = value.get("want")
        edits.move(row.node, add=[row.target] if want is True else [], remove=[row.target] if want is False else [],
                   reset=[row.target] if want is None else [])


def apply(ids: Optional[Iterable[int]] = None) -> dict:
    query = Change.query.filter_by(status="pending").order_by(Change.id)
    if ids:
        query = query.filter(Change.id.in_(list(ids)))
    keys = [row.id for row in query]
    scope = Scope()
    touched: Dict[str, set] = {}
    done, failed = [], []
    for key in keys:
        row = db.session.get(Change, key)
        try:
            run_change(row)
            db.session.flush()
        except edits.EditError as error:
            db.session.rollback()
            row = db.session.get(Change, key)
            row.status, row.message, row.updated = "failed", str(error), now()
            db.session.commit()
            failed.append(key)
            continue
        row.corpora = scope.corpora(row.node)
        row.status, row.applied, row.message = "applied", now(), None
        db.session.commit()
        for name in row.corpora:
            touched.setdefault(name, set()).add(row.node)
        done.append(key)
    made = {name: jobs.refresh_corpus(name, nodes).id for name, nodes in sorted(touched.items())}
    for key in done:
        row = db.session.get(Change, key)
        row.jobs = [made[name] for name in row.corpora or [] if name in made]
    db.session.commit()
    return {"applied": len(done), "failed": len(failed), "jobs": [db.session.get(Job, item).json() for item in sorted(set(made.values()))]}


def cancel(ids: Iterable[int]) -> int:
    count = 0
    for row in Change.query.filter(Change.id.in_(list(ids)), Change.status == "pending"):
        row.status, row.updated = "cancelled", now()
        count += 1
    db.session.commit()
    return count


def log(identifier: str, kind: str, source: str, job: Optional[Job] = None, scope: Optional[Scope] = None, **values) -> Change:
    scope = scope or Scope()
    user_id, user = actor()
    row = Change(kind=kind, node=identifier, status="applied", source=source, user_id=user_id, user=user,
                 corpora=scope.corpora(identifier), applied=now(), jobs=[job.id] if job else [], **values)
    db.session.add(row)
    return row


def log_saved(identifier: str, before: dict, after: dict, source: str, job: Optional[Job], scope: Optional[Scope] = None) -> None:
    scope = scope or Scope()
    for name in sorted(set(before) | set(after)):
        if name in ("title", "description") or ":" in name:
            if before.get(name) != after.get(name):
                log(identifier, "field", source, job, scope, field=name, before=before.get(name), value={"value": after.get(name)})


def create(identifier: str, title: str, parent: Optional[str] = None) -> Collection:
    identifier, title = (identifier or "").strip(), " ".join((title or "").split())
    if not identifier or not IDENTIFIER.match(identifier):
        raise edits.EditError("give an id with no space")
    if not title:
        raise edits.EditError("the title cannot be empty")
    if Collection.query.filter_by(identifier=identifier).first() is not None:
        raise edits.EditError(f"{identifier} is already used")
    above = edits.find(parent) if parent else catalog.site_root()
    if above.resource:
        raise edits.EditError(f"{above.identifier} is a text, it cannot hold anything")
    collection = Collection(identifier=identifier, title=title, resource=False, dublin_core={}, extensions={})
    db.session.add(collection)
    db.session.flush()
    db.session.add(ParentEdit(child_id=collection.id, parent_id=above.id, keep=True))
    edits.link(above.id, collection.id, True)
    catalog.count_children()
    log(identifier, "create", "editor", target=above.identifier, value={"value": title})
    return collection


def made_here(collection: Collection) -> bool:
    return collection.identifier != config.ROOT_ID and not collection.resource and \
        NodeSource.query.filter_by(collection_id=collection.id).first() is None


def remove(identifier: str) -> None:
    collection = edits.find(identifier)
    if not made_here(collection):
        raise edits.EditError("only a collection made here can be removed, the others come from the corpus files")
    if db.session.execute(select(parent_child_association.c.child_id).where(parent_child_association.c.parent_id == collection.id)).first():
        raise edits.EditError("move what is inside first")
    parents = [row.identifier for row in Collection.query.join(
        ParentEdit, ParentEdit.parent_id == Collection.id).filter(ParentEdit.child_id == collection.id)]
    for row in Change.query.filter(Change.status == "pending").filter((Change.node == identifier) | (Change.target == identifier)):
        row.status, row.message = "cancelled", "the collection was removed"
    catalog.drop_collections([collection.id])
    catalog.count_children()
    log(identifier, "delete", "editor", target=parents[0] if parents else None, value={"value": collection.title}, scope=Scope())


def tree_parts() -> tuple:
    rows = db.session.execute(select(Collection.id, Collection.identifier, Collection.title, Collection.resource)).all()
    nodes = {key: (identifier, title, bool(resource)) for key, identifier, title, resource in rows}
    children: Dict[int, List[int]] = {}
    parents: Dict[int, List[int]] = {}
    for parent, child in db.session.execute(select(parent_child_association.c.parent_id, parent_child_association.c.child_id)):
        children.setdefault(parent, []).append(child)
        parents.setdefault(child, []).append(parent)
    root = next((key for key, value in nodes.items() if value[0] == config.ROOT_ID), None)
    return nodes, children, parents, root


def tree_order(nodes: dict, keys) -> List[int]:
    return sorted(keys, key=lambda key: ((nodes[key][1] or "").lower(), nodes[key][0]))


def tree_level(nodes: dict, children: dict, parents: dict, root: Optional[int], key: Optional[int]) -> List[int]:
    if key is not None and key != root:
        return tree_order(nodes, {child for child in children.get(key, []) if child in nodes and not nodes[child][2]})
    top = {child for child in children.get(root, []) if child in nodes and not nodes[child][2]} if root is not None else set()
    top |= {key for key, value in nodes.items() if not value[2] and key != root and not parents.get(key)}
    return tree_order(nodes, top)


def tree(parent: str = "", start: int = 0, limit: int = 200, upto: str = "") -> dict:
    nodes, children, parents, root = tree_parts()
    by_identifier = {value[0]: key for key, value in nodes.items()}
    key = by_identifier.get(parent) if parent else None
    if parent and (key is None or nodes[key][2]):
        raise edits.EditError(f"unknown collection {parent}")
    level = tree_level(nodes, children, parents, root, key)
    wanted = by_identifier.get(upto)
    if wanted in level:
        limit = max(limit, level.index(wanted) + 1 - start)
    edited = set(db.session.scalars(select(Edit.collection_id).distinct())) | set(db.session.scalars(select(ParentEdit.child_id).distinct()))
    waiting = set(db.session.scalars(select(Change.node).where(Change.status == "pending").distinct()))
    mine = set(db.session.scalars(select(NodeSource.collection_id).distinct()))
    items = []
    for child in level[start:start + limit]:
        identifier, title, _ = nodes[child]
        below = [other for other in children.get(child, []) if other in nodes]
        items.append({"identifier": identifier, "title": title, "collections": sum(1 for other in below if not nodes[other][2]),
                      "texts": sum(1 for other in below if nodes[other][2]), "edited": child in edited, "pending": identifier in waiting,
                      "made": child not in mine and identifier != config.ROOT_ID})
    count = sum(1 for value in nodes.values() if not value[2] and value[0] != config.ROOT_ID)
    return {"parent": parent, "items": items, "total": len(level), "start": start, "limit": limit, "more": start + limit < len(level),
            "count": count, "root": config.ROOT_ID}


def tree_path(identifier: str) -> List[str]:
    nodes, children, parents, root = tree_parts()
    by_identifier = {value[0]: key for key, value in nodes.items()}
    key = by_identifier.get(identifier)
    if key is None:
        raise edits.EditError(f"unknown node {identifier}")
    path, seen = [], {key}
    while True:
        above = [other for other in tree_order(nodes, parents.get(key, [])) if other != root and other not in seen and not nodes[other][2]]
        if not above:
            break
        key = above[0]
        seen.add(key)
        path.append(nodes[key][0])
    return list(reversed(path))


def change_json(row: Change, titles: Dict[str, str], found: Dict[int, dict]) -> dict:
    return {
        "id": row.id, "kind": row.kind, "node": row.node, "title": titles.get(row.node) or (row.value or {}).get("value") or row.node,
        "field": row.field, "target": row.target, "target_title": titles.get(row.target) if row.target else None,
        "value": row.value or {}, "before": row.before, "status": row.status, "corpora": row.corpora or [],
        "source": row.source, "user": row.user, "message": row.message,
        "jobs": [found[key] for key in row.jobs or [] if key in found],
        "created": row.created.isoformat() if row.created else None,
        "applied": row.applied.isoformat() if row.applied else None,
    }


def listing(state: str = "pending", limit: int = 300) -> dict:
    query = Change.query
    if state == "pending":
        rows = query.filter_by(status="pending").order_by(Change.id).limit(2000).all()
    else:
        rows = query.filter(Change.status != "pending").order_by(Change.id.desc()).limit(limit).all()
    names = {row.node for row in rows} | {row.target for row in rows if row.target}
    titles = dict(db.session.execute(select(Collection.identifier, Collection.title).where(Collection.identifier.in_(names))).all()) if names else {}
    keys = {key for row in rows for key in row.jobs or []}
    found = {job.id: job.json() for job in Job.query.filter(Job.id.in_(keys))} if keys else {}
    return {"items": [change_json(row, titles, found) for row in rows],
            "pending": Change.query.filter_by(status="pending").count()}


def members(identifier: str, limit: int = 200) -> dict:
    collection = edits.find(identifier)
    keys = list(db.session.scalars(select(parent_child_association.c.child_id).where(parent_child_association.c.parent_id == collection.id)))
    rows = []
    for batch in catalog.batches(keys):
        rows += Collection.query.filter(Collection.id.in_(batch)).all()
    rows.sort(key=lambda item: ((item.title or "").lower(), item.identifier))
    groups = {"collections": [item for item in rows if not item.resource], "texts": [item for item in rows if item.resource]}
    return {name: [{"identifier": item.identifier, "title": item.title} for item in found[:limit]] for name, found in groups.items()} | {
        "counts": {name: len(found) for name, found in groups.items()}}


def extras(identifier: str) -> dict:
    collection = edits.find(identifier)
    return {"pending": overlay(identifier), "members": members(identifier), "made": made_here(collection),
            "corpora": Scope().corpora(identifier)}
