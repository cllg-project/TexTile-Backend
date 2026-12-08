import os
import re
from collections import Counter
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Set, Tuple

from dapytains.app.database import Collection, Navigation, db, parent_child_association
from dapytains.metadata.xml_parser import Catalog, parse
from lxml import etree
from sqlalchemy import and_, delete, insert, or_, select, text

from . import config
from .models import Corpus, Edit, LinkSource, NodeSource, ParentEdit, Title

FIELD = re.compile(r"^(title|description|(dc|ext):[A-Za-z][\w.-]*)$")
GROUPS = {"dc": "dublin_core", "ext": "extensions"}
TEI_NS = {"t": "http://www.tei-c.org/ns/1.0"}


class CatalogError(Exception):
    pass


class FirstWins(dict):
    def __init__(self):
        super().__init__()
        self.duplicates: List[dict] = []

    def __setitem__(self, key, value):
        if key in self:
            if self[key].title != value.title:
                self.duplicates.append({"identifier": key, "kept": self[key].title, "ignored": value.title})
            return
        super().__setitem__(key, value)


@dataclass
class Parsed:
    root: str
    objects: Dict[str, object]
    links: List[Tuple[str, str]]
    duplicates: List[dict] = field(default_factory=list)

    @property
    def resources(self) -> Dict[str, object]:
        return {key: value for key, value in self.objects.items() if value.resource}

    def keep_texts(self, wanted) -> None:
        self.objects = {key: value for key, value in self.objects.items() if not value.resource or wanted(value)}


def read(path: str) -> Parsed:
    if not os.path.isfile(path):
        raise CatalogError(f"catalog not found: {path}")
    tree = Catalog(objects=FirstWins())
    try:
        tree, root = parse(path, tree)
    except Exception as error:
        raise CatalogError(f"catalog cannot be read: {type(error).__name__}: {str(error)[:300]}")
    links = [pair for pair in dict.fromkeys(tree.relationships) if pair[0] != pair[1]]
    return Parsed(root=root.identifier, objects=tree.objects, links=links, duplicates=tree.objects.duplicates)


def node_data(obj) -> dict:
    model = Collection.from_class(obj)
    return {
        "title": " ".join((model.title or "").split()),
        "description": model.description,
        "dublin_core": dict(model.dublin_core or {}),
        "extensions": dict(model.extensions or {}),
    }


def get_field(data: dict, name: str):
    if name in ("title", "description"):
        return data.get(name)
    kind, _, term = name.partition(":")
    return (data.get(GROUPS[kind]) or {}).get(term)


def set_field(data: dict, name: str, value, cleared: bool = False) -> None:
    if name in ("title", "description"):
        data[name] = None if cleared else value
        return
    kind, _, term = name.partition(":")
    group = dict(data.get(GROUPS[kind]) or {})
    if cleared or not value:
        group.pop(term, None)
    else:
        group[term] = value
    data[GROUPS[kind]] = group


def with_edits(data: dict, edits: Iterable[Edit]) -> dict:
    out = {**data, "dublin_core": dict(data.get("dublin_core") or {}), "extensions": dict(data.get("extensions") or {})}
    for edit in edits:
        set_field(out, edit.field, edit.value, edit.cleared)
    return out


def current_data(collection: Collection) -> dict:
    return {
        "title": collection.title, "description": collection.description,
        "dublin_core": dict(collection.dublin_core or {}), "extensions": dict(collection.extensions or {}),
    }


def batches(values: Iterable, size: int = 500):
    values = list(values)
    for start in range(0, len(values), size):
        yield values[start:start + size]


def site_root() -> Collection:
    root = Collection.query.filter_by(identifier=config.ROOT_ID).first()
    if root is None:
        root = Collection(identifier=config.ROOT_ID, title=config.ROOT_TITLE, resource=False)
        db.session.add(root)
        db.session.flush()
    return root


def owners(identifiers: Iterable[str], corpus: Corpus) -> Dict[str, str]:
    found = {}
    for batch in batches(identifiers):
        rows = db.session.execute(
            select(Collection.identifier, Corpus.name)
            .join(NodeSource, NodeSource.collection_id == Collection.id)
            .join(Corpus, Corpus.id == NodeSource.corpus_id)
            .where(Collection.identifier.in_(batch), Corpus.id != corpus.id, Collection.resource.is_(True))
        )
        found.update({identifier: name for identifier, name in rows})
    return found


def root_owner(corpus: Corpus, root: str) -> Optional[str]:
    if not root or root == config.ROOT_ID:
        return None
    other = Corpus.query.filter(Corpus.root == root, Corpus.id != corpus.id).order_by(Corpus.id).first()
    if other is not None:
        return other.name
    return db.session.scalar(
        select(Corpus.name).join(NodeSource, NodeSource.corpus_id == Corpus.id)
        .join(Collection, Collection.id == NodeSource.collection_id)
        .where(Collection.identifier == root, Corpus.id != corpus.id).order_by(Corpus.id).limit(1))


def check_root(corpus: Corpus, parsed: Parsed) -> None:
    owner = root_owner(corpus, parsed.root)
    if owner:
        raise CatalogError(f"the catalog root {parsed.root} is already used by corpus {owner}, "
                           f"give this catalog its own root id")


def included_nodes(parsed: Parsed, texts: Set[str]) -> List[str]:
    parents: Dict[str, Set[str]] = {}
    for parent, child in parsed.links:
        parents.setdefault(child, set()).add(parent)
    keep, queue = set(texts), list(texts)
    while queue:
        for parent in parents.get(queue.pop(), ()):
            if parent in parsed.objects and parent not in keep:
                keep.add(parent)
                queue.append(parent)
    return [identifier for identifier in parsed.objects if identifier in keep]


def resolve(collection_ids: Iterable[int]) -> int:
    changed = 0
    for batch in batches(set(collection_ids)):
        sources: Dict[int, Tuple[tuple, dict]] = {}
        rows = db.session.execute(
            select(NodeSource.collection_id, Corpus.rank, Corpus.id, NodeSource.data)
            .join(Corpus, Corpus.id == NodeSource.corpus_id)
            .where(NodeSource.collection_id.in_(batch))
        )
        for collection_id, rank, corpus_id, data in rows:
            order = (rank, corpus_id)
            if collection_id not in sources or order < sources[collection_id][0]:
                sources[collection_id] = (order, data)
        picked = {row.collection_id: row.title for row in Title.query.filter(Title.collection_id.in_(batch))}
        edits: Dict[int, List[Edit]] = {}
        for edit in Edit.query.filter(Edit.collection_id.in_(batch)).order_by(Edit.field):
            edits.setdefault(edit.collection_id, []).append(edit)
        for collection in Collection.query.filter(Collection.id.in_(batch)):
            current = current_data(collection)
            if collection.id in sources:
                data = sources[collection.id][1]
                wanted = {
                    "title": picked.get(collection.id) or data["title"],
                    "description": data.get("description"),
                    "dublin_core": data.get("dublin_core") or {},
                    "extensions": data.get("extensions") or {},
                }
            elif collection.id in edits:
                wanted = dict(current)
                for edit in edits[collection.id]:
                    set_field(wanted, edit.field, edit.original, edit.original is None)
            else:
                continue
            wanted = with_edits(wanted, edits.get(collection.id, []))
            if wanted != current:
                for key, value in wanted.items():
                    setattr(collection, key, value)
                changed += 1
    return changed


def write_navigation(collection: Collection, stored: str, nav: dict) -> None:
    collection.filepath = stored
    collection.citeStructure = nav["citeStructure"]
    collection.default_tree = nav["default_tree"]
    row = Navigation.query.filter_by(collection_id=collection.id).first()
    if row is None:
        db.session.add(Navigation(collection_id=collection.id, paths=nav["paths"], references=nav["references"]))
    else:
        row.paths = nav["paths"]
        row.references = nav["references"]


def drop_collections(collection_ids: List[int]) -> None:
    for batch in batches(collection_ids):
        db.session.execute(delete(Navigation).where(Navigation.collection_id.in_(batch)))
        db.session.execute(delete(parent_child_association).where(or_(
            parent_child_association.c.parent_id.in_(batch), parent_child_association.c.child_id.in_(batch))))
        db.session.execute(delete(LinkSource).where(or_(LinkSource.parent_id.in_(batch), LinkSource.child_id.in_(batch))))
        db.session.execute(delete(Title).where(Title.collection_id.in_(batch)))
        db.session.execute(delete(Edit).where(Edit.collection_id.in_(batch)))
        db.session.execute(delete(ParentEdit).where(or_(ParentEdit.parent_id.in_(batch), ParentEdit.child_id.in_(batch))))
        db.session.execute(delete(Collection).where(Collection.id.in_(batch)))


def descendants(collection_ids: Iterable[int]) -> Set[int]:
    children: Dict[int, List[int]] = {}
    for parent_id, child_id in db.session.execute(
            select(parent_child_association.c.parent_id, parent_child_association.c.child_id)):
        children.setdefault(parent_id, []).append(child_id)
    seen: Set[int] = set()
    stack = list(collection_ids)
    while stack:
        for child in children.get(stack.pop(), []):
            if child not in seen:
                seen.add(child)
                stack.append(child)
    return seen


def count_children() -> None:
    db.session.execute(text(
        "UPDATE collections SET nb_children = "
        "(SELECT COUNT(*) FROM parent_child_association WHERE parent_id = collections.id)"
    ))


def merge(corpus: Corpus, parsed: Optional[Parsed], texts: Dict[str, Optional[dict]]) -> dict:
    stats = Counter()
    included = included_nodes(parsed, set(texts)) if parsed else []
    ids: Dict[str, int] = {identifier: key for identifier, key in db.session.execute(
        select(Collection.identifier, Collection.id))}
    kinds = {}
    for batch in batches([i for i in included if i in ids]):
        kinds.update(dict(db.session.execute(
            select(Collection.identifier, Collection.resource).where(Collection.identifier.in_(batch))).all()))
    for identifier in included:
        if identifier in kinds and bool(kinds[identifier]) != bool(parsed.objects[identifier].resource):
            raise CatalogError(f"{identifier} is a text in one corpus and a collection in another")

    mine = {node.collection_id: node for node in NodeSource.query.filter_by(corpus_id=corpus.id)}
    touched: Set[int] = set()
    created = []
    for identifier in included:
        data = node_data(parsed.objects[identifier])
        key = ids.get(identifier)
        if key is None:
            collection = Collection(
                identifier=identifier, title=data["title"], description=data["description"],
                resource=bool(parsed.objects[identifier].resource),
                dublin_core=data["dublin_core"], extensions=data["extensions"],
            )
            db.session.add(collection)
            created.append((collection, data))
        elif key not in mine:
            db.session.add(NodeSource(corpus_id=corpus.id, collection_id=key, data=data))
            touched.add(key)
            stats["shared"] += 1
        elif mine[key].data != data:
            mine[key].data = data
            touched.add(key)
            stats["updated"] += 1
    db.session.flush()
    for collection, data in created:
        ids[collection.identifier] = collection.id
        db.session.add(NodeSource(corpus_id=corpus.id, collection_id=collection.id, data=data))
    stats["added"] = len(created)

    for identifier, prepared in texts.items():
        if prepared is not None:
            write_navigation(db.session.get(Collection, ids[identifier]), prepared["stored"], prepared["nav"])

    keep = set(included)
    wanted = {(ids[parent], ids[child]) for parent, child in (parsed.links if parsed else []) if parent in keep and child in keep}
    if parsed and parsed.root in keep and parsed.root != config.ROOT_ID:
        wanted.add((site_root().id, ids[parsed.root]))
    have = {(link.parent_id, link.child_id) for link in LinkSource.query.filter_by(corpus_id=corpus.id)}
    if wanted != have:
        existing = set(db.session.execute(select(parent_child_association.c.parent_id, parent_child_association.c.child_id)).all())
        existing = {tuple(pair) for pair in existing}
        moved = {(edit.parent_id, edit.child_id): edit.keep for edit in ParentEdit.query.all()}
        for parent_id, child_id in wanted - have:
            db.session.add(LinkSource(corpus_id=corpus.id, parent_id=parent_id, child_id=child_id))
            if (parent_id, child_id) not in existing and moved.get((parent_id, child_id)) is not False:
                db.session.execute(insert(parent_child_association).values(parent_id=parent_id, child_id=child_id))
        stats["links_added"] = len(wanted - have)
        gone_links = have - wanted
        if gone_links:
            others = {(link.parent_id, link.child_id) for link in LinkSource.query.filter(LinkSource.corpus_id != corpus.id)}
            for parent_id, child_id in gone_links:
                db.session.execute(delete(LinkSource).where(and_(
                    LinkSource.corpus_id == corpus.id, LinkSource.parent_id == parent_id, LinkSource.child_id == child_id)))
                if (parent_id, child_id) not in others and not moved.get((parent_id, child_id)):
                    db.session.execute(delete(parent_child_association).where(and_(
                        parent_child_association.c.parent_id == parent_id, parent_child_association.c.child_id == child_id)))
            stats["links_removed"] = len(gone_links)

    kept_ids = {ids[identifier] for identifier in included}
    gone = [node for key, node in mine.items() if key not in kept_ids]
    removed_texts: List[str] = []
    if gone:
        gone_ids = [node.collection_id for node in gone]
        still_used = set()
        for batch in batches(gone_ids):
            still_used.update(db.session.scalars(select(NodeSource.collection_id).where(
                NodeSource.collection_id.in_(batch), NodeSource.corpus_id != corpus.id)))
        doomed = [key for key in gone_ids if key not in still_used]
        for batch in batches(doomed):
            removed_texts += list(db.session.scalars(select(Collection.identifier).where(
                Collection.id.in_(batch), Collection.resource.is_(True))))
        for node in gone:
            db.session.delete(node)
        db.session.flush()
        drop_collections(doomed)
        touched.update(still_used)
        stats["removed"] = len(doomed)
        stats["released"] = len(still_used)

    db.session.flush()
    stats["retitled"] = resolve(touched)
    if stats["added"] or stats.get("removed") or stats.get("links_added") or stats.get("links_removed"):
        count_children()
    out = {**{key: value for key, value in stats.items() if value}, "removed_texts": removed_texts}
    if parsed:
        corpus.root = parsed.root
        if parsed.root in ids:
            out["root_shared_with"] = sorted(db.session.scalars(
                select(Corpus.name).join(NodeSource, NodeSource.corpus_id == Corpus.id)
                .where(NodeSource.collection_id == ids[parsed.root], Corpus.id != corpus.id)))
    return out


def shared_titles(limit: int = 200, q: str = "") -> List[dict]:
    rows = db.session.execute(
        select(Collection.id, Collection.identifier, Collection.title, Collection.resource, Corpus.name, NodeSource.data)
        .join(NodeSource, NodeSource.collection_id == Collection.id)
        .join(Corpus, Corpus.id == NodeSource.corpus_id)
        .order_by(Collection.identifier, Corpus.rank, Corpus.id)
    )
    grouped: Dict[int, dict] = {}
    for key, identifier, title, resource, corpus, data in rows:
        item = grouped.setdefault(key, {"identifier": identifier, "title": title, "resource": bool(resource), "titles": {}})
        item["titles"][corpus] = data["title"]
    picked = {row.collection_id for row in Title.query.all()}
    wanted = " ".join(q.lower().split())
    out = []
    for key, item in grouped.items():
        if len(set(item["titles"].values())) > 1:
            hay = " ".join([item["identifier"], *item["titles"].values()]).lower()
            if not wanted or wanted in hay:
                out.append({**item, "default": next(iter(item["titles"].values())), "picked": key in picked})
    return out[:limit]


def pick_title(identifier: str, title: Optional[str]) -> Collection:
    collection = Collection.query.filter_by(identifier=identifier).first()
    if collection is None:
        raise CatalogError(f"unknown collection: {identifier}")
    Title.query.filter_by(collection_id=collection.id).delete()
    Edit.query.filter_by(collection_id=collection.id, field="title").delete()
    if title:
        db.session.add(Title(collection_id=collection.id, title=title))
    db.session.flush()
    resolve([collection.id])
    if title and collection.title != title:
        collection.title = title
    return collection


def unlisted(parsed: Parsed, limit: int = 50) -> List[str]:
    listed = {os.path.normpath(obj.filepath) for obj in parsed.resources.values() if obj.filepath}
    found = []
    for folder in sorted({os.path.dirname(path) for path in listed}):
        if not os.path.isdir(folder):
            continue
        for name in sorted(os.listdir(folder)):
            path = os.path.join(folder, name)
            if not name.endswith(".xml") or path in listed:
                continue
            with open(path, "rb") as handle:
                if b"<TEI" in handle.read(4096):
                    found.append(path)
        if len(found) >= limit:
            break
    return found[:limit]


def tei_info(path: str) -> Optional[dict]:
    try:
        root = etree.parse(path).getroot()
    except (etree.XMLSyntaxError, OSError):
        return None
    if etree.QName(root).localname != "TEI":
        return None

    def first(query: str) -> str:
        return " ".join(str(root.xpath(f"string({query})", namespaces=TEI_NS)).split())

    edition = first("t:text/t:body/t:div[@type='edition'][1]/@n")
    found = edition if ":" in edition else ""
    found = found or first("@xml:id") or first(
        "t:teiHeader/t:fileDesc/t:publicationStmt/t:idno[@type='urn' or @type='URN' or @type='uri' or @type='URI'][1]")
    return {
        "id": found, "title": first("t:teiHeader/t:fileDesc/t:titleStmt/t:title[1]"),
        "author": first("t:teiHeader/t:fileDesc/t:titleStmt/t:author[1]"),
    }


def generate(folder: str, name: str) -> str:
    root = etree.Element("collection", identifier=f"corpus:{name}")
    etree.SubElement(root, "title").text = name
    members = etree.SubElement(root, "members")
    seen: Set[str] = set()
    for current, folders, files in os.walk(folder):
        folders[:] = sorted(item for item in folders if not item.startswith(".") and item != "__MACOSX")
        for filename in sorted(files):
            path = os.path.join(current, filename)
            if not filename.lower().endswith(".xml") or filename.startswith("."):
                continue
            info = tei_info(path)
            if info is None:
                continue
            relative = os.path.splitext(os.path.relpath(path, folder))[0].replace(os.sep, "/")
            identifier = info["id"] if info["id"] and info["id"] not in seen else f"{name}:{relative}"
            seen.add(identifier)
            item = etree.SubElement(members, "resource", identifier=identifier, filepath=os.path.abspath(path))
            etree.SubElement(item, "title").text = info["title"] or os.path.basename(relative)
            if info["author"]:
                core = etree.SubElement(item, "dublinCore")
                etree.SubElement(core, "{http://purl.org/dc/terms/}creator").text = info["author"]
    target = config.path("catalogs", f"{name}.xml")
    os.makedirs(os.path.dirname(target), exist_ok=True)
    etree.ElementTree(root).write(target, encoding="UTF-8", xml_declaration=True, pretty_print=True)
    return target
