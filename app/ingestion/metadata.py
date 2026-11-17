from typing import List, Optional, Set

from dapytains.app.database import Collection

from .export import clean, dated, work_date


def values(collection: Collection, term: str) -> List[str]:
    found = (collection.dublin_core or {}).get(term) or []
    if not isinstance(found, list):
        found = [found]
    return [clean(item.get("value") if isinstance(item, dict) else item) for item in found if item]


def parent_of(collection: Collection, roots: Set[str]) -> Optional[Collection]:
    parents = [parent for parent in collection.parents if parent.identifier not in roots and not parent.resource]
    return min(parents, key=lambda parent: parent.id) if parents else None


def base(text: Collection, corpus: str, roots: Set[str]) -> dict:
    work = parent_of(text, roots) or text
    author = parent_of(work, roots) if work is not text else None
    creators = values(work, "creator")
    if author is not None:
        author_data = {"id": author.identifier, "name": author.title, **dated((values(author, "date") or [None])[0])}
    else:
        identifier = work.identifier.rsplit(".", 1)[0] if "." in work.identifier else work.identifier
        author_data = {"id": identifier, "name": creators[0] if creators else work.title}
    work_data = {"urn": work.identifier, "title": work.title, **work_date(values(work, "date"), text.description)}
    if creators:
        work_data["creator"] = creators
    if values(work, "identifier"):
        work_data["identifiers"] = values(work, "identifier")
    description = clean(text.description)
    return {
        "corpus": corpus, "author": author_data, "work": work_data,
        "edition": {"description": description} if description else {},
        "text_title": text.title,
    }
