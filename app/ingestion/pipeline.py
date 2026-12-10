import fnmatch
import gzip
import json
import os
import shutil
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor, as_completed
from typing import Callable, Dict, Iterable, Iterator, List, Optional

from dapytains.app.database import Collection, db

from . import assets, catalog, config, indexer, lemmas, metadata, sources, taggers
from .export import derive_text, read_documents
from .manifest import combine, file_sha, files_sha, name_sha
from .models import Corpus, Job, Text
from .prepare import prepare_text


class IngestError(Exception):
    pass


class Tracker:
    def __init__(self, callback: Optional[Callable] = None, report: Optional[dict] = None):
        self.callback, self.report = callback, report
        self.name, self.done, self.total, self.sent = "", 0, 0, 0.0

    def step(self, name: str, total: int = 0) -> None:
        self.name, self.done, self.total = name, 0, total
        self.send(force=True)

    def tick(self, count: int = 1) -> None:
        self.done += count
        self.send()

    def at(self, done: int, total: Optional[int] = None) -> None:
        self.done, self.total = done, self.total if total is None else total
        self.send()

    def send(self, force: bool = False) -> None:
        if self.callback and (force or time.time() - self.sent > 1):
            self.sent = time.time()
            self.callback(self.name, self.done, self.total, self.snapshot() if force else None)

    def snapshot(self) -> Optional[dict]:
        return None if self.report is None else json.loads(json.dumps(self.report))


def each(function: Callable[[dict], dict], jobs: List[dict], workers: int) -> Iterator[dict]:
    if not jobs:
        return
    if workers <= 0:
        for job in jobs:
            yield function(job)
        return
    with ProcessPoolExecutor(max_workers=min(workers, len(jobs))) as pool:
        for future in as_completed([pool.submit(function, job) for job in jobs]):
            yield future.result()


def get_corpus(name: str) -> Corpus:
    corpus = Corpus.query.filter_by(name=name).first()
    if corpus is None:
        raise IngestError(f"unknown corpus: {name}")
    return corpus


def save_corpus(name: str, source: str, catalog_path: str, kind: str = "internal", ref: Optional[str] = None,
                xsl: Optional[List[str]] = None, params: Optional[dict] = None, rank: Optional[int] = None,
                only: Optional[str] = None, with_lemmas: Optional[bool] = None, models: Optional[dict] = None) -> Corpus:
    if kind not in config.KINDS:
        raise IngestError(f"kind must be one of {', '.join(config.KINDS)}")
    if not name or not name.replace("-", "").replace("_", "").isalnum():
        raise IngestError("the corpus name can only have letters, digits, - and _")
    if source == config.UPLOAD and ref:
        raise IngestError("a ref needs a git url as source, an uploaded zip has none")
    if source != config.UPLOAD:
        for other in Corpus.query.filter(Corpus.name != name):
            if (other.source, other.catalog or "", other.only or None, other.ref or None) == (source, catalog_path or "", only or None, ref or None):
                raise IngestError(f"corpus {other.name} already takes these texts from the same place")
    corpus = Corpus.query.filter_by(name=name).first()
    if corpus is None:
        if rank is None:
            rank = (db.session.query(db.func.max(Corpus.rank)).scalar() or 0) + 10
        corpus = Corpus(name=name)
    corpus.source, corpus.catalog, corpus.kind, corpus.ref = source, catalog_path or "", kind, ref or None
    corpus.xsl, corpus.params, corpus.only = list(xsl or []), dict(params or {}), only or None
    if with_lemmas is not None:
        corpus.lemmas = bool(with_lemmas)
    if models is not None:
        try:
            corpus.models = taggers.clean_models(models)
        except taggers.ModelError as error:
            raise IngestError(str(error))
    if rank is not None:
        corpus.rank = rank
    db.session.add(corpus)
    db.session.commit()
    return corpus


def stylesheet_paths(corpus: Corpus, folder: str) -> List[str]:
    found = []
    for item in corpus.xsl or []:
        options = [item] if os.path.isabs(item) else [os.path.join(folder, item), os.path.join(config.ASSETS, item)]
        path = next((option for option in options if os.path.isfile(option)), None)
        if path is None:
            raise IngestError(f"stylesheet not found: {item}")
        found.append(path)
    return found


def docs_path(corpus: Corpus, identifier: str) -> str:
    return config.path("chunks", corpus.name, f"{name_sha(identifier)}.jsonl.gz")


def clear_cache(identifier: str) -> None:
    from ..prerendering import DiskPrerenderedCache
    shutil.rmtree(DiskPrerenderedCache.ROOT / DiskPrerenderedCache.sha_subfolders(identifier), ignore_errors=True)


def drop_stored(path: Optional[str]) -> None:
    if path and os.path.abspath(path).startswith(config.path("tei") + os.sep):
        shutil.rmtree(os.path.dirname(path), ignore_errors=True)


def text_row(rows: Dict[str, Text], corpus: Corpus, identifier: str, path: str) -> Text:
    row = rows.get(identifier)
    if row is None:
        row = rows[identifier] = Text(corpus_id=corpus.id, identifier=identifier, path=path)
        db.session.add(row)
    row.path = path
    return row


def retire(row: Text) -> bool:
    if row.state or row.derived or row.indexed:
        row.status, row.state, row.checked = "removed", None, None
        return True
    db.session.delete(row)
    return False


def output_key() -> str:
    return files_sha([config.html_xsl(), assets.path("text"), assets.path("elastic")], extra={"version": config.OUTPUT_VERSION})


def restamp(path: str, base: dict) -> None:
    documents = list(read_documents(path))
    with gzip.open(path + ".part", "wt", encoding="utf-8") as handle:
        for document in documents:
            edition = {key: value for key, value in (document.get("edition") or {}).items() if key != "description"}
            document.update({**base, "edition": {**edition, **(base.get("edition") or {})}})
            handle.write(json.dumps(document, ensure_ascii=False) + "\n")
    os.replace(path + ".part", path)


def scan(corpus: Corpus, folder: str, parsed: catalog.Parsed, force: bool, report: dict):
    xsl = stylesheet_paths(corpus, folder)
    cite = config.auto_cite_words()
    rng, sch = assets.path("rng"), assets.path("sch")
    tei_key = files_sha([*xsl, rng, sch], extra={**(corpus.params or {}), "auto cite": cite, "cite rule": 2})
    rows = {row.identifier: row for row in Text.query.filter_by(corpus_id=corpus.id)}
    owned = catalog.owners(parsed.resources, corpus)
    jobs, counts = [], Counter()
    for identifier, obj in parsed.resources.items():
        relative = os.path.relpath(obj.filepath, folder) if obj.filepath else ""
        row = rows.get(identifier)
        if identifier in owned:
            row = text_row(rows, corpus, identifier, relative)
            row.status, row.checked = "conflict", None
            row.messages = [f"id already used by corpus {owned[identifier]}"]
            counts["conflict"] += 1
            continue
        if not obj.filepath or not os.path.isfile(obj.filepath):
            row = text_row(rows, corpus, identifier, relative)
            row.status, row.checked, row.messages = "error", None, [f"file not found: {relative or 'no filepath'}"]
            counts["error"] += 1
            continue
        sha = file_sha(obj.filepath)
        key = combine(sha, tei_key)
        fresh = row is not None and not force and row.checked == key and row.status in ("valid", "invalid")
        if fresh and (row.state is None or (row.stored and os.path.isfile(row.stored))):
            row.path = relative
            counts["unchanged"] += 1
            continue
        change = "modified" if row is not None and row.state else "added"
        counts[change] += 1
        jobs.append({
            "identifier": identifier, "source": obj.filepath, "path": relative, "sha": sha, "key": key, "change": change,
            "target": config.path("tei", corpus.name, key[:2], key[:16], os.path.basename(obj.filepath)),
            "xsl": xsl, "params": corpus.params or {}, "rng": rng, "sch": sch,
            "timeout": config.text_timeout(), "auto_cite": cite,
        })
    report["texts"] = dict(counts, total=len(parsed.resources))
    return rows, jobs


def apply(corpus: Corpus, parsed: catalog.Parsed, rows: Dict[str, Text], jobs: List[dict], results: Dict[str, dict],
          commit: Optional[str], report: dict) -> List[str]:
    by_id = {job["identifier"]: job for job in jobs}
    before = {identifier: row.stored for identifier, row in rows.items()}
    texts: Dict[str, Optional[dict]] = {}
    for identifier in parsed.resources:
        row, result = rows.get(identifier), results.get(identifier)
        if result is not None and result["status"] == "valid":
            texts[identifier] = {"stored": by_id[identifier]["target"], "nav": result["nav"]}
        elif row is not None and row.state and row.status != "conflict":
            texts[identifier] = None
    stale, changed, problems = [], [], []
    try:
        stats = catalog.merge(corpus, parsed, texts)
        for identifier, result in results.items():
            job = by_id[identifier]
            row = text_row(rows, corpus, identifier, job["path"])
            row.sha, row.status = job["sha"], result["status"]
            row.messages = result["messages"] or result["warnings"]
            row.checked = job["key"] if result["status"] in ("valid", "invalid") else None
            if result["status"] == "valid":
                if row.stored and row.stored != job["target"]:
                    stale.append(row.stored)
                row.state, row.stored = job["key"], job["target"]
                row.lang = result["nav"].get("lang") or config.guess_lang(identifier) or None
                changed.append(identifier)
            else:
                problems.append({"identifier": identifier, "path": job["path"], "status": result["status"],
                                 "messages": result["messages"][:5]})
        for identifier, row in rows.items():
            if identifier not in parsed.resources and row.status != "removed" and retire(row):
                changed.append(identifier)
        corpus.commit = commit
        db.session.commit()
    except BaseException:
        db.session.rollback()
        for job in jobs:
            if before.get(job["identifier"]) != job["target"]:
                drop_stored(job["target"])
        raise
    for path in stale:
        drop_stored(path)
    for identifier in changed:
        clear_cache(identifier)
    removed = stats.pop("removed_texts")
    shared = stats.pop("root_shared_with", [])
    report["catalog"] = {**stats, "duplicates": parsed.duplicates[:50], "root_shared_with": shared}
    report["problems"] = problems[:200]
    report["texts"]["invalid"] = sum(1 for item in problems if item["status"] == "invalid")
    report["texts"]["failed"] = sum(1 for item in problems if item["status"] == "error")
    report["texts"]["removed"] = len(removed)
    return changed


def roots() -> set:
    return {item.root for item in Corpus.query.all() if item.root} | {config.ROOT_ID}


def stamp(rows: Iterable[Text], corpora: Dict[int, Corpus]) -> int:
    tops, count = roots(), 0
    for row in rows:
        collection = Collection.query.filter_by(identifier=row.identifier).first()
        target = docs_path(corpora[row.corpus_id], row.identifier)
        if collection is None or not os.path.isfile(target):
            continue
        base = metadata.base(collection, corpora[row.corpus_id].name, tops)
        meta = combine(json.dumps(base, sort_keys=True))
        if row.meta != meta:
            restamp(target, base)
            row.meta, row.indexed = meta, None
            count += 1
    return count


def derive(corpora: List[Corpus], workers: int, tracker: Tracker, report: dict, force: bool = False) -> None:
    out_key, limit = output_key(), str(config.text_timeout())
    html, text, elastic = assets.path("html"), assets.path("text"), assets.path("elastic")
    tops = roots()
    jobs, keys, rows, counts = [], {}, {}, Counter()
    for corpus in corpora:
        old = taggers.keys_for(corpus, legacy=True)
        for row in Text.query.filter(Text.corpus_id == corpus.id, Text.state.isnot(None)):
            collection = Collection.query.filter_by(identifier=row.identifier).first()
            if collection is None:
                continue
            base = metadata.base(collection, corpus.name, tops)
            key, meta = combine(row.state, out_key), combine(json.dumps(base, sort_keys=True))
            target = docs_path(corpus, row.identifier)
            if row.derived == key and os.path.isfile(target) and not force:
                if row.meta != meta:
                    restamp(target, base)
                    row.meta, row.indexed = meta, None
                    counts["renamed"] += 1
                continue
            if row.stopped == combine(key, limit) and not force:
                counts["skipped"] += 1
                continue
            if row.models is None and row.lemmas and row.lemmas == taggers.stamp(row.derived, old):
                row.models = {lang: model for lang, model in old.items() if lang == row.lang}
            rows[row.identifier], keys[row.identifier] = row, (key, meta)
            jobs.append({
                "identifier": row.identifier, "filepath": row.stored, "docs": target, "lang": row.lang,
                "base": base, "render": True, "html": html, "text": text,
                "elastic": elastic, "timeout": config.text_timeout(),
            })
    db.session.commit()
    tracker.step("chunks", len(jobs))
    failed = []
    for number, result in enumerate(each(derive_text, jobs, workers), 1):
        row = rows[result["identifier"]]
        if result["status"] == "ok":
            row.derived, row.meta = keys[row.identifier]
            row.chunks, row.lang = result["chunks"], result["lang"] or row.lang
            row.indexed = row.lemmas = row.stopped = row.tagged = None
            counts["texts"] += 1
            counts["chunks"] += len(result["chunks"])
            counts["words"] += result["words"]
        else:
            row.derived = row.chunks = None
            row.stopped = combine(keys[row.identifier][0], limit) if result.get("slow") else None
            row.messages = result["messages"]
            failed.append({"identifier": row.identifier, "messages": result["messages"]})
        if number % 20 == 0:
            db.session.commit()
        tracker.tick()
    db.session.commit()
    report["chunks"] = {**counts, "failed": failed[:200]}


def pending_rows(corpus: Optional[Corpus] = None) -> List[Text]:
    query = Text.query.filter(Text.state.isnot(None), Text.derived.isnot(None))
    if corpus is not None:
        query = query.filter(Text.corpus_id == corpus.id)
    return query.all()


def corpus_names() -> Dict[int, Corpus]:
    return {corpus.id: corpus for corpus in Corpus.query.all()}


def forget(row: Text, corpus: Corpus) -> None:
    drop_stored(row.stored)
    path = docs_path(corpus, row.identifier)
    if os.path.exists(path):
        os.remove(path)
    clear_cache(row.identifier)
    db.session.delete(row)


def push(corpus: Optional[Corpus], tracker: Tracker, report: dict) -> None:
    es = indexer.client()
    name = indexer.ensure(es, config.CHUNKS_INDEX)
    corpora = corpus_names()
    gone = Text.query.filter(Text.status == "removed")
    if corpus is not None:
        gone = gone.filter(Text.corpus_id == corpus.id)
    counts = Counter()
    for row in gone.all():
        counts["deleted"] += indexer.delete_text(es, name, row.identifier)
        forget(row, corpora[row.corpus_id])
    lost = Text.query.filter(Text.state.isnot(None), Text.derived.is_(None), Text.indexed.isnot(None))
    if corpus is not None:
        lost = lost.filter(Text.corpus_id == corpus.id)
    for row in lost.all():
        counts["deleted"] += indexer.delete_text(es, name, row.identifier)
        row.indexed = None
    db.session.commit()
    rows = [row for row in pending_rows(corpus) if row.indexed != row.derived]
    keys, old = taggers.keys_by_corpus(corpora), taggers.keys_by_corpus(corpora, legacy=True)
    tracker.step("index", len(rows))
    for number, row in enumerate(rows, 1):
        missing, seen, used = Counter(), set(), {}
        mine = taggers.text_keys(row, keys[row.corpus_id], old[row.corpus_id])

        def prepare(document: dict) -> dict:
            document = lemmas.attach(document, mine, seen)
            model = lemmas.model_for(document, mine)
            if model:
                used[document.get("lang") or ""] = model
            if model and not document.get("tokens"):
                missing["tokens"] += 1
            return document

        counts["documents"] += indexer.replace_text(es, name, row.identifier, docs_path(corpora[row.corpus_id], row.identifier), prepare)
        row.indexed = row.derived
        row.lemmas = None if missing["tokens"] else taggers.stamp(row.derived, used)
        row.tagged = None if missing["tokens"] else sorted(seen) or None
        if not missing["tokens"]:
            row.models = used
        counts["texts"] += 1
        if number % 20 == 0:
            db.session.commit()
        tracker.tick()
    db.session.commit()
    es.indices.refresh(index=name)
    report["index"] = {"name": name, **counts}


def rebuild(tracker: Tracker, report: dict) -> None:
    es = indexer.client()
    corpora = corpus_names()
    for row in Text.query.filter(Text.status == "removed").all():
        forget(row, corpora[row.corpus_id])
    db.session.commit()
    rows = pending_rows()
    tracker.step("index", len(rows))
    keys, old = taggers.keys_by_corpus(corpora), taggers.keys_by_corpus(corpora, legacy=True)
    texts = [(row.identifier, docs_path(corpora[row.corpus_id], row.identifier),
              taggers.text_keys(row, keys[row.corpus_id], old[row.corpus_id])) for row in rows]
    result = indexer.rebuild(es, config.CHUNKS_INDEX, texts, lemmas.attach, lambda done: tracker.at(done))
    for row in rows:
        row.indexed = row.derived
    db.session.commit()
    report["index"] = result


def lemma_tasks(rows: Iterable[Text], corpora: Dict[int, Corpus], again: bool = False) -> Dict[str, Dict[str, str]]:
    tasks: Dict[str, Dict[str, str]] = {}
    keys = taggers.keys_by_corpus(corpora)
    for row in rows:
        found = lemmas.pending(read_documents(docs_path(corpora[row.corpus_id], row.identifier)), keys[row.corpus_id], again)
        for model, items in found.items():
            tasks.setdefault(model, {}).update(items)
    return tasks


def push_tokens(rows: List[Text], corpora: Dict[int, Corpus], tracker: Tracker) -> int:
    es = indexer.client()
    name = indexer.ensure(es, config.CHUNKS_INDEX)
    sent, keys = 0, taggers.keys_by_corpus(corpora)
    tracker.step("tokens", len(rows))
    for row in rows:
        mine, seen = keys[row.corpus_id], set()
        documents = [lemmas.attach(doc, mine, seen) for doc in read_documents(docs_path(corpora[row.corpus_id], row.identifier))]
        used = {doc.get("lang") or "": model for doc in documents if (model := lemmas.model_for(doc, mine))}
        complete = all(doc.get("tokens") for doc in documents if lemmas.model_for(doc, mine))
        if row.indexed == row.derived:
            sent += indexer.update_tokens(es, name, documents)
            if complete:
                row.lemmas = taggers.stamp(row.derived, used)
                row.tagged = sorted(seen) or None
                row.models = used
        tracker.tick()
    db.session.commit()
    es.indices.refresh(index=name)
    return sent


def untagged(corpus: Optional[Corpus] = None, again: bool = False, outdated: bool = False) -> List[Text]:
    corpora = corpus_names()
    keys, old = taggers.keys_by_corpus(corpora), taggers.keys_by_corpus(corpora, legacy=True)
    wanted = {corpus.id} if corpus is not None else {key for key, item in corpora.items() if item.lemmas}
    found = []
    for row in pending_rows(corpus):
        if row.corpus_id not in wanted:
            continue
        have = taggers.text_keys(row, keys[row.corpus_id], old[row.corpus_id])
        if again or row.lemmas != taggers.stamp(row.derived, have) or (outdated and taggers.behind(row, have, keys[row.corpus_id])):
            found.append(row)
    return found


def lemmatise(corpus: Optional[Corpus], tracker: Tracker, report: dict, index: bool = True, tagging: bool = True,
              again: bool = False, outdated: bool = False) -> None:
    corpora = corpus_names()
    rows = untagged(corpus, again and tagging, outdated and tagging)
    tasks = lemma_tasks(rows, corpora, again) if tagging else {}
    tracker.step("lemmas", sum(len(items) for items in tasks.values()))
    tagged, errors = 0, []
    if tasks:
        try:
            tagged, errors = lemmas.run(tasks, lambda done, total: tracker.at(done, total), specs=taggers.specs(tasks))
        except lemmas.LemmaError as error:
            errors = [str(error)]
    report["lemmas"] = {"tagged": tagged, "models": {model: len(items) for model, items in tasks.items()}}
    if index:
        report["lemmas"]["documents"] = push_tokens(rows, corpora, tracker)
    report["lemmas"]["outdated"] = taggers.waiting(corpus)
    report["errors"] += [f"lemmas: {error}" for error in errors]


def read_catalog(corpus: Corpus, folder: str, report: dict) -> catalog.Parsed:
    path = os.path.join(folder, corpus.catalog) if corpus.catalog else catalog.generate(folder, corpus.name)
    parsed = catalog.read(path)
    catalog.check_root(corpus, parsed)
    report["unlisted"] = [os.path.relpath(path, folder) for path in catalog.unlisted(parsed)]
    if corpus.only:
        parsed.keep_texts(lambda obj: bool(obj.filepath) and fnmatch.fnmatch(os.path.relpath(obj.filepath, folder), corpus.only))
    return parsed


def check(name: str, ref: Optional[str] = None, callback: Optional[Callable] = None) -> dict:
    corpus = get_corpus(name)
    report: dict = {"corpus": name, "errors": [], "seconds": {}}
    tracker = Tracker(callback, report)
    os.makedirs(config.data_dir(), exist_ok=True)

    started = time.time()
    tracker.step("fetch")
    folder, commit = sources.fetch(corpus.name, corpus.source, ref or corpus.ref)
    report["commit"], report["previous"] = commit, corpus.commit
    report["seconds"]["fetch"] = round(time.time() - started, 1)

    started = time.time()
    tracker.step("scan")
    parsed = read_catalog(corpus, folder, report)
    try:
        rows, jobs = scan(corpus, folder, parsed, False, report)
        waiting = {job["identifier"] for job in jobs}
        gone = [row for identifier, row in rows.items() if identifier not in parsed.resources and row.status != "removed"]
        steady = [row for identifier, row in rows.items() if row.state and identifier in parsed.resources and identifier not in waiting]
        out_key, limit = output_key(), str(config.text_timeout())
        outdated = {row.identifier for row in steady if row.derived != combine(row.state, out_key)
                    and row.stopped != combine(combine(row.state, out_key), limit)}
        changes = [{"identifier": job["identifier"], "path": job["path"], "change": job["change"]} for job in jobs]
        changes += [{"identifier": row.identifier, "path": row.path, "change": "removed"} for row in gone]
        report["texts"]["removed"] = len(gone)
        report["outdated"] = len(outdated)
        report["unindexed"] = sum(1 for row in steady if row.indexed != row.derived and row.identifier not in outdated)
        report["changes"] = sorted(changes, key=lambda item: item["path"])[:200]
    finally:
        db.session.rollback()
    report["current"] = not (waiting or gone or report["outdated"] or report["unindexed"])
    report["seconds"]["scan"] = round(time.time() - started, 1)
    return report


def run(name: str, ref: Optional[str] = None, workers: Optional[int] = None, force: bool = False, index: bool = True,
        with_lemmas: Optional[bool] = None, callback: Optional[Callable[[str, int, int], None]] = None) -> dict:
    corpus = get_corpus(name)
    workers = config.workers() if workers is None else workers
    report: dict = {"corpus": name, "errors": [], "seconds": {}}
    tracker = Tracker(callback, report)
    os.makedirs(config.data_dir(), exist_ok=True)

    def timed(label: str, started: float) -> None:
        report["seconds"][label] = round(time.time() - started, 1)

    started = time.time()
    tracker.step("fetch")
    folder, commit = sources.fetch(corpus.name, corpus.source, ref or corpus.ref)
    report["commit"] = commit
    timed("fetch", started)

    started = time.time()
    tracker.step("scan")
    parsed = read_catalog(corpus, folder, report)
    rows, jobs = scan(corpus, folder, parsed, force, report)
    timed("scan", started)

    started = time.time()
    tracker.step("validate", len(jobs))
    results = {}
    for result in each(prepare_text, jobs, workers):
        results[result["identifier"]] = result
        tracker.tick()
    timed("validate", started)

    started = time.time()
    tracker.step("catalog")
    apply(corpus, parsed, rows, jobs, results, commit, report)
    timed("catalog", started)

    started = time.time()
    everyone = bool(report["catalog"].get("retitled"))
    derive(Corpus.query.all() if everyone else [corpus], workers, tracker, report, force)
    timed("chunks", started)

    if index:
        started = time.time()
        try:
            push(None if everyone else corpus, tracker, report)
        except Exception as error:
            db.session.rollback()
            report["errors"].append(f"index: {type(error).__name__}: {str(error)[:300]}")
        timed("index", started)

    if (corpus.lemmas if with_lemmas is None else with_lemmas) and index and not report["errors"]:
        report["next"] = [{"corpus": corpus.name, "action": "lemmas", "options": {}}]
    return report


def index(name: Optional[str] = None, full: bool = False, workers: Optional[int] = None,
          callback: Optional[Callable[[str, int, int], None]] = None) -> dict:
    report: dict = {"corpus": name, "errors": [], "seconds": {}}
    tracker = Tracker(callback, report)
    corpus = get_corpus(name) if name and not full else None
    started = time.time()
    derive([corpus] if corpus else Corpus.query.all(), config.workers() if workers is None else workers, tracker, report)
    report["seconds"]["chunks"] = round(time.time() - started, 1)
    started = time.time()
    if full:
        rebuild(tracker, report)
    else:
        push(corpus, tracker, report)
    report["seconds"]["index"] = round(time.time() - started, 1)
    return report


def below(identifiers: Iterable[str]) -> set:
    ids = dict(db.session.execute(db.select(Collection.identifier, Collection.id)).all())
    start = {ids[item] for item in identifiers if item in ids}
    keep = catalog.descendants(start) | start
    return {identifier for identifier, key in ids.items() if key in keep}


def refresh(nodes: Optional[List[str]] = None, callback: Optional[Callable[[str, int, int], None]] = None,
            name: Optional[str] = None) -> dict:
    corpus = get_corpus(name) if name else None
    report: dict = {"corpus": name, "errors": [], "seconds": {}}
    tracker = Tracker(callback, report)
    started = time.time()
    tracker.step("chunks")
    corpora = corpus_names()
    wanted = below(nodes) if nodes else None
    rows = [row for row in pending_rows(corpus) if wanted is None or row.identifier in wanted]
    report["chunks"] = {"texts": len(rows), "restamped": stamp(rows, corpora)}
    db.session.commit()
    report["seconds"]["chunks"] = round(time.time() - started, 1)
    started = time.time()
    try:
        push(corpus, tracker, report)
    except Exception as error:
        db.session.rollback()
        report["errors"].append(f"index: {type(error).__name__}: {str(error)[:300]}")
    report["seconds"]["index"] = round(time.time() - started, 1)
    return report


def try_model(model: str, text: str, callback: Optional[Callable[[str, int, int], None]] = None) -> dict:
    report: dict = {"corpus": None, "errors": [], "seconds": {}}
    tracker = Tracker(callback, report)
    started = time.time()
    key = taggers.key_of(model)
    if key is None:
        raise IngestError(f"unknown model: {model}")
    text = " ".join((text or "").split())[:2000]
    if not text:
        raise IngestError("give a short text to tag")
    tracker.step("lemmas", 1)
    name = lemmas.key(key, text)
    try:
        tagged, errors = lemmas.run({key: {name: text}}, specs=taggers.specs([key]))
    except lemmas.LemmaError as error:
        tagged, errors = 0, [str(error)]
    report["try"] = {"model": model, "text": text, "tokens": lemmas.cached(key, text) or []}
    report["errors"] += [f"lemmas: {error}" for error in errors]
    report["seconds"]["lemmas"] = round(time.time() - started, 1)
    return report


def tag(name: Optional[str] = None, callback: Optional[Callable[[str, int, int], None]] = None, tagging: bool = True,
        again: bool = False, outdated: bool = False) -> dict:
    report: dict = {"corpus": name, "errors": [], "seconds": {}}
    started = time.time()
    lemmatise(get_corpus(name) if name else None, Tracker(callback, report), report, tagging=tagging, again=again, outdated=outdated)
    report["seconds"]["lemmas"] = round(time.time() - started, 1)
    return report


def remove(name: str, callback: Optional[Callable[[str, int, int], None]] = None) -> dict:
    corpus = get_corpus(name)
    report: dict = {"corpus": name, "errors": [], "seconds": {}}
    tracker = Tracker(callback, report)
    tracker.step("catalog")
    try:
        stats = catalog.merge(corpus, None, {})
        for row in Text.query.filter_by(corpus_id=corpus.id):
            retire(row)
        db.session.commit()
    except BaseException:
        db.session.rollback()
        raise
    report["catalog"] = {key: value for key, value in stats.items() if not isinstance(value, list)}
    push(corpus, tracker, report)
    db.session.delete(corpus)
    db.session.commit()
    for folder in (config.path("tei", name), config.path("chunks", name), config.path("sources", name)):
        shutil.rmtree(folder, ignore_errors=True)
    for path in (sources.zip_path(name), sources.zip_path(name) + ".sha", config.path("catalogs", f"{name}.xml")):
        if os.path.exists(path):
            os.remove(path)
    return report


def last_check(corpus: Corpus) -> Optional[dict]:
    jobs = Job.query.filter(Job.corpus == corpus.name, Job.action.in_(("check", "run")), Job.status.in_(("done", "failed")),
                            Job.finished >= corpus.updated).order_by(Job.id.desc()).limit(10)
    for job in jobs:
        report = job.report or {}
        texts = report.get("texts") or {}
        found = {"job": job.id, "at": job.finished.isoformat(), "commit": report.get("commit")}
        if job.action == "check" and job.status == "done":
            waiting = {key: texts.get(key, 0) for key in ("added", "modified", "removed")}
            waiting.update(outdated=report.get("outdated", 0), unindexed=report.get("unindexed", 0))
            return {**found, **waiting, "current": bool(report.get("current"))}
        if job.action == "run" and "catalog" in report:
            return {**found, "added": 0, "modified": 0, "removed": 0, "outdated": 0, "unindexed": 0, "current": job.status == "done"}
    return None


def uploaded(corpus: Corpus) -> Optional[dict]:
    path = sources.zip_path(corpus.name)
    if corpus.source != config.UPLOAD or not os.path.isfile(path):
        return None
    sha = sources.zip_sha(corpus.name)
    return {"sha": sha, "size": os.path.getsize(path), "live": corpus.commit == f"zip:{sha}",
            "at": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(os.path.getmtime(path)))}


def summary(corpus: Corpus) -> dict:
    rows = db.session.query(Text.status, Text.state, Text.derived, Text.indexed, Text.lemmas, Text.models, Text.lang).filter(
        Text.corpus_id == corpus.id).all()
    counts = Counter(row.status for row in rows)
    live = [row for row in rows if row.state is not None]
    chunked = [row for row in live if row.derived is not None]
    indexed = sum(1 for row in chunked if row.indexed == row.derived)
    keys, old = taggers.keys_for(corpus), taggers.keys_for(corpus, legacy=True)
    tagged = sum(1 for row in chunked if row.lemmas == taggers.stamp(row.derived, taggers.text_keys(row, keys, old)))
    return {**corpus.json(), "texts": dict(counts), "live": len(live), "chunked": len(chunked), "indexed": indexed,
            "lemmatised": tagged, "outdated_lemmas": taggers.waiting(corpus, chunked), "check": last_check(corpus), "zip": uploaded(corpus)}
