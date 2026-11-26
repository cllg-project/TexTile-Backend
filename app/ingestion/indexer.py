import json
import re
from datetime import datetime
from typing import Callable, Iterable, Iterator, List, Optional, Tuple

from elasticsearch import helpers

from . import config
from .export import read_documents
from .manifest import file_sha


class IndexError_(Exception):
    pass


def client():
    from ..search_routes.config import es
    return es


def mapping() -> dict:
    with open(config.MAPPING, encoding="utf-8") as handle:
        body = json.load(handle)
    body["mappings"]["_meta"] = {"mapping": file_sha(config.MAPPING)}
    return body


def live(es, alias: str) -> List[str]:
    if not es.indices.exists_alias(name=alias):
        return []
    return sorted(es.indices.get_alias(name=alias).keys())


def versions(es, alias: str) -> List[str]:
    found = es.indices.get(index=f"{alias}_*", allow_no_indices=True, ignore_unavailable=True)
    return sorted(name for name in found if re.fullmatch(re.escape(alias) + r"_\d{14}", name))


def check_plugin(es) -> None:
    plugins = {row.get("component") for row in es.cat.plugins(format="json")}
    if "analysis-icu" not in plugins:
        raise IndexError_("elasticsearch needs the analysis-icu plugin for the chunks index")


def create(es, alias: str) -> str:
    check_plugin(es)
    name = f"{alias}_{datetime.now().strftime('%Y%m%d%H%M%S')}"
    while es.indices.exists(index=name):
        name = f"{alias}_{int(name.rsplit('_', 1)[1]) + 1}"
    es.indices.create(index=name, body=mapping())
    return name


def swap(es, alias: str, new_index: str, keep: int = 1) -> List[str]:
    previous = live(es, alias)
    actions = [{"remove": {"index": old, "alias": alias}} for old in previous]
    actions.append({"add": {"index": new_index, "alias": alias}})
    es.indices.update_aliases(actions=actions)
    others = [name for name in versions(es, alias) if name != new_index]
    doomed = others[:-keep] if keep > 0 else others
    for name in doomed:
        es.indices.delete(index=name)
    return doomed


def ensure(es, alias: str) -> str:
    current = live(es, alias)
    if not current:
        if es.indices.exists(index=alias):
            raise IndexError_(f"{alias} is a plain index, remove it or pick another ELASTICSEARCH_CHUNKS_INDEX")
        name = create(es, alias)
        swap(es, alias, name)
        return name
    name = current[-1]
    meta = es.indices.get_mapping(index=name)[name]["mappings"].get("_meta") or {}
    if meta.get("mapping") != file_sha(config.MAPPING):
        raise IndexError_("the chunks mapping changed, run flask ingest index --rebuild")
    return name


def delete_text(es, index: str, urn: str) -> int:
    done = es.delete_by_query(index=index, query={"term": {"text_urn": urn}}, refresh=True, conflicts="proceed")
    return done.get("deleted", 0)


def actions(index: str, path: str, prepare: Optional[Callable[[dict], dict]] = None) -> Iterator[dict]:
    for document in read_documents(path):
        if prepare:
            document = prepare(document)
        yield {"_index": index, "_id": document["id"], "_source": document}


def send(es, items: Iterable[dict], skip_missing: bool = False) -> int:
    sent = 0
    for ok, info in helpers.streaming_bulk(
            es.options(request_timeout=120), items, chunk_size=40, max_chunk_bytes=20 * 1024 * 1024, raise_on_error=False):
        if not ok:
            if skip_missing and (info.get("update") or {}).get("status") == 404:
                continue
            raise IndexError_(f"elasticsearch refused a document: {str(info)[:300]}")
        sent += 1
    return sent


def replace_text(es, index: str, urn: str, path: str, prepare: Optional[Callable[[dict], dict]] = None) -> int:
    delete_text(es, index, urn)
    return send(es, actions(index, path, prepare))


def update_tokens(es, index: str, documents: Iterable[dict]) -> int:
    items = (
        {"_op_type": "update", "_index": index, "_id": document["id"],
         "doc": {"tokens": document["tokens"], "annotations": document["annotations"]}}
        for document in documents if document.get("tokens")
    )
    return send(es, items, skip_missing=True)


def rebuild(es, alias: str, texts: Iterable[Tuple[str, str, dict]], prepare: Optional[Callable[[dict, dict], dict]] = None,
            progress: Optional[Callable[[int], None]] = None, keep: int = 1) -> dict:
    name = create(es, alias)
    count = 0
    try:
        for done, (urn, path, keys) in enumerate(texts, 1):
            count += send(es, actions(name, path, (lambda document, keys=keys: prepare(document, keys)) if prepare else None))
            if progress:
                progress(done)
        es.indices.refresh(index=name)
    except BaseException:
        es.indices.delete(index=name, ignore_unavailable=True)
        raise
    removed = swap(es, alias, name, keep)
    return {"index": name, "documents": count, "removed": removed}
