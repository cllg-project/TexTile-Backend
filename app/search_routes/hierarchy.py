"""
The collection hierarchy, read once from the database and kept for a short while.

Everything that needs to walk it (the `within=` scope of the search, the concordance and the
statistics, the collection and manuscript lists) used to query the whole table on every
request. They now share one snapshot of plain data, rebuilt at most every
HIERARCHY_CACHE_SECONDS (default 60) per worker, so a catalog ingested by the CLI shows up
within that time.
"""
import os
from typing import Any, Callable, Dict, List, NamedTuple, Optional, Set, Tuple

from dapytains.app.database import Collection, db, parent_child_association
from sqlalchemy import func, select, text

from ..cache import versioned
from .text import fold

HIERARCHY_CACHE_SECONDS = float(os.getenv("HIERARCHY_CACHE_SECONDS", "60"))


class Node(NamedTuple):
    id: int
    identifier: str
    title: str
    description: Optional[str]
    resource: bool
    nb_children: Optional[int]
    search_text: str          # title and description, folded, for substring search
    child_count: int


class Snapshot(NamedTuple):
    nodes: Dict[int, Node]
    by_identifier: Dict[str, int]
    children: Dict[int, List[int]]
    has_parent: Set[int]


class Built(NamedTuple):
    snap: Snapshot
    derived: Dict[str, Any]


DERIVED: Dict[str, Tuple[Callable, Optional[Callable]]] = {}


def derive(name: str, build: Callable, stamp: Optional[Callable] = None) -> None:
    DERIVED[name] = (build, stamp)


def stamp() -> tuple:
    rows = db.session.execute(text(
        "SELECT count(id), max(id), sum(length(title)), sum(length(description)), sum(length(dublin_core)), "
        f"sum(length(extensions)) FROM {Collection.__tablename__}")).first()
    links = db.session.execute(select(
        func.count(), func.sum(parent_child_association.c.parent_id * 7919 + parent_child_association.c.child_id))
        .select_from(parent_child_association)).first()
    found = [guarded(extra) for _, extra in DERIVED.values() if extra]
    return (tuple(rows), tuple(links), *(None if isinstance(value, Exception) else value for value in found))


def guarded(make: Callable, *args):
    try:
        return make(*args)
    except Exception as error:
        return error


@versioned(HIERARCHY_CACHE_SECONDS, stamp)
def built() -> Built:
    snap = build()
    return Built(snap, {name: guarded(make, snap) for name, (make, _) in DERIVED.items()})


def snapshot() -> Snapshot:
    return built().snap


def derived(name: str):
    found = built()
    value = found.derived.get(name)
    if value is None or isinstance(value, Exception):
        value = found.derived[name] = DERIVED[name][0](found.snap)
    return value


def build() -> Snapshot:
    children: Dict[int, List[int]] = {}
    has_parent: Set[int] = set()
    for parent_id, child_id in db.session.query(
        parent_child_association.c.parent_id, parent_child_association.c.child_id
    ):
        children.setdefault(parent_id, []).append(child_id)
        has_parent.add(child_id)

    nodes: Dict[int, Node] = {}
    for row in db.session.query(
        Collection.id, Collection.identifier, Collection.title, Collection.description,
        Collection.resource, Collection.nb_children,
    ):
        nodes[row.id] = Node(
            id=row.id, identifier=row.identifier, title=row.title or "", description=row.description,
            resource=bool(row.resource), nb_children=row.nb_children,
            search_text=fold(f"{row.title or ''} {row.description or ''}"),
            child_count=len(children.get(row.id, [])),
        )
    return Snapshot(nodes, {n.identifier: n.id for n in nodes.values()}, children, has_parent)


def descendants(identifier: str) -> Optional[Tuple[Set[str], Set[str]]]:
    """
    Identifiers of everything below a collection, at any depth.

    Returns (collection_identifiers, resource_identifiers), or None when the
    identifier is unknown. The collection itself is not included.
    """
    snap = snapshot()
    root = snap.by_identifier.get(identifier)
    if root is None:
        return None

    seen: Set[int] = {root}
    stack = [root]
    collections: Set[str] = set()
    resources: Set[str] = set()
    while stack:
        for child in snap.children.get(stack.pop(), []):
            if child in seen or child not in snap.nodes:
                continue
            seen.add(child)
            node = snap.nodes[child]
            (resources if node.resource else collections).add(node.identifier)
            stack.append(child)
    return collections, resources


def manuscripts() -> List[Node]:
    """All manuscripts (resources), by title."""
    return sorted((n for n in snapshot().nodes.values() if n.resource), key=lambda n: n.title)


def collections() -> List[Node]:
    """All collections below the root, by title."""
    snap = snapshot()
    return sorted((n for n in snap.nodes.values() if not n.resource and n.id in snap.has_parent), key=lambda n: n.title)
