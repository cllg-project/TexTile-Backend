from datetime import datetime, timezone

from dapytains.app.database import db, JSONEncoded


class JSON(JSONEncoded):
    cache_ok = True


def now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class Corpus(db.Model):
    __tablename__ = "ingest_corpus"

    id = db.Column(db.Integer, primary_key=True)
    name = db.Column(db.String, nullable=False, unique=True)
    kind = db.Column(db.String, nullable=False, default="internal")
    source = db.Column(db.String, nullable=False)
    ref = db.Column(db.String)
    catalog = db.Column(db.String, nullable=False)
    only = db.Column(db.String)
    xsl = db.Column(JSON)
    params = db.Column(JSON)
    rank = db.Column(db.Integer, nullable=False, default=0)
    commit = db.Column(db.String)
    root = db.Column(db.String)
    lemmas = db.Column(db.Boolean, nullable=False, default=False)
    models = db.Column(JSON)
    kept = db.Column(JSON)
    created = db.Column(db.DateTime, default=now)
    updated = db.Column(db.DateTime, default=now, onupdate=now)

    def json(self) -> dict:
        return {
            "name": self.name, "kind": self.kind, "source": self.source, "ref": self.ref,
            "catalog": self.catalog, "only": self.only, "xsl": self.xsl or [], "params": self.params or {},
            "rank": self.rank, "commit": self.commit, "root": self.root,
            "lemmas": bool(self.lemmas), "models": self.models or {},
            "updated": self.updated.isoformat() if self.updated else None,
        }


class Text(db.Model):
    __tablename__ = "ingest_text"
    __table_args__ = (db.UniqueConstraint("corpus_id", "identifier"),)

    id = db.Column(db.Integer, primary_key=True)
    corpus_id = db.Column(db.Integer, db.ForeignKey("ingest_corpus.id"), nullable=False, index=True)
    identifier = db.Column(db.String, nullable=False, index=True)
    path = db.Column(db.String, nullable=False)
    sha = db.Column(db.String)
    status = db.Column(db.String, nullable=False, default="new")
    messages = db.Column(JSON)
    checked = db.Column(db.String)
    state = db.Column(db.String)
    stored = db.Column(db.String)
    derived = db.Column(db.String)
    stopped = db.Column(db.String)
    meta = db.Column(db.String)
    indexed = db.Column(db.String)
    lemmas = db.Column(db.String)
    tagged = db.Column(JSON)
    models = db.Column(JSON)
    lang = db.Column(db.String)
    chunks = db.Column(JSON)
    updated = db.Column(db.DateTime, default=now, onupdate=now)

    def json(self) -> dict:
        return {
            "identifier": self.identifier, "path": self.path, "status": self.status,
            "messages": self.messages or [], "live": self.state is not None,
            "indexed": self.state is not None and self.indexed == self.derived and self.derived is not None,
            "lang": self.lang, "chunks": len(self.chunks or []), "tagged": self.tagged or [], "models": self.models or {},
            "updated": self.updated.isoformat() if self.updated else None,
        }


class NodeSource(db.Model):
    __tablename__ = "ingest_node"
    __table_args__ = (db.UniqueConstraint("corpus_id", "collection_id"),)

    id = db.Column(db.Integer, primary_key=True)
    corpus_id = db.Column(db.Integer, db.ForeignKey("ingest_corpus.id"), nullable=False, index=True)
    collection_id = db.Column(db.Integer, db.ForeignKey("collections.id"), nullable=False, index=True)
    data = db.Column(JSON, nullable=False)


class LinkSource(db.Model):
    __tablename__ = "ingest_link"

    corpus_id = db.Column(db.Integer, db.ForeignKey("ingest_corpus.id"), primary_key=True)
    parent_id = db.Column(db.Integer, db.ForeignKey("collections.id"), primary_key=True)
    child_id = db.Column(db.Integer, db.ForeignKey("collections.id"), primary_key=True)


class Title(db.Model):
    __tablename__ = "ingest_title"

    collection_id = db.Column(db.Integer, db.ForeignKey("collections.id"), primary_key=True)
    title = db.Column(db.String, nullable=False)


class Edit(db.Model):
    __tablename__ = "ingest_edit"

    collection_id = db.Column(db.Integer, db.ForeignKey("collections.id"), primary_key=True)
    field = db.Column(db.String, primary_key=True)
    value = db.Column(JSON)
    cleared = db.Column(db.Boolean, nullable=False, default=False)
    original = db.Column(JSON)
    updated = db.Column(db.DateTime, default=now, onupdate=now)


class ParentEdit(db.Model):
    __tablename__ = "ingest_parent"

    child_id = db.Column(db.Integer, db.ForeignKey("collections.id"), primary_key=True)
    parent_id = db.Column(db.Integer, db.ForeignKey("collections.id"), primary_key=True)
    keep = db.Column(db.Boolean, nullable=False, default=True)
    updated = db.Column(db.DateTime, default=now, onupdate=now)


class LemmaModel(db.Model):
    __tablename__ = "ingest_model"

    id = db.Column(db.Integer, primary_key=True)
    name = db.Column(db.String, nullable=False, unique=True)
    lang = db.Column(db.String, nullable=False)
    base = db.Column(db.String, nullable=False)
    files = db.Column(JSON, nullable=False)
    path = db.Column(db.String)
    sha = db.Column(db.String, nullable=False)
    note = db.Column(db.Text)
    created = db.Column(db.DateTime, default=now)

    def json(self) -> dict:
        return {
            "name": self.name, "lang": self.lang, "base": self.base, "kind": "upload", "note": self.note or "",
            "files": [{"file": item["file"], "tasks": item.get("tasks") or []} for item in self.files or []],
            "path": self.path or "", "version": self.sha[:8], "created": self.created.isoformat() if self.created else None,
        }


class TaggerRun(db.Model):
    __tablename__ = "ingest_tagger"

    sig = db.Column(db.String, primary_key=True)
    model = db.Column(db.String, nullable=False, index=True)
    about = db.Column(JSON, nullable=False)
    created = db.Column(db.DateTime, default=now)
    used = db.Column(db.DateTime, default=now)

    def json(self) -> dict:
        return {"id": self.sig, **(self.about or {}), "first": self.created.isoformat() if self.created else None,
                "last": self.used.isoformat() if self.used else None}


class LemmaDefault(db.Model):
    __tablename__ = "ingest_lemma_lang"

    lang = db.Column(db.String, primary_key=True)
    model = db.Column(db.String, nullable=False)


class Job(db.Model):
    __tablename__ = "ingest_job"

    id = db.Column(db.Integer, primary_key=True)
    corpus = db.Column(db.String, index=True)
    action = db.Column(db.String, nullable=False, default="run")
    options = db.Column(JSON)
    status = db.Column(db.String, nullable=False, default="queued", index=True)
    step = db.Column(db.String)
    done = db.Column(db.Integer, default=0)
    total = db.Column(db.Integer, default=0)
    report = db.Column(JSON)
    error = db.Column(db.Text)
    created = db.Column(db.DateTime, default=now)
    started = db.Column(db.DateTime)
    stepped = db.Column(db.DateTime)
    moved = db.Column(db.DateTime)
    finished = db.Column(db.DateTime)

    def json(self, full: bool = False) -> dict:
        from .progress import progress

        data = {
            "id": self.id, "corpus": self.corpus, "action": self.action, "status": self.status,
            "step": self.step, "done": self.done or 0, "total": self.total or 0, "error": self.error,
            "created": self.created.isoformat() if self.created else None,
            "started": self.started.isoformat() if self.started else None,
            "finished": self.finished.isoformat() if self.finished else None,
            **progress(self, now()),
        }
        if full:
            data["options"] = self.options or {}
            data["report"] = self.report or {}
        return data


class Change(db.Model):
    __tablename__ = "ingest_change"

    id = db.Column(db.Integer, primary_key=True)
    kind = db.Column(db.String, nullable=False)
    node = db.Column(db.String, nullable=False, index=True)
    field = db.Column(db.String)
    target = db.Column(db.String)
    value = db.Column(JSON)
    before = db.Column(JSON)
    status = db.Column(db.String, nullable=False, default="pending", index=True)
    corpora = db.Column(JSON)
    source = db.Column(db.String, nullable=False, default="editor")
    user_id = db.Column(db.Integer)
    user = db.Column(db.String)
    message = db.Column(db.Text)
    jobs = db.Column(JSON)
    created = db.Column(db.DateTime, default=now)
    updated = db.Column(db.DateTime, default=now, onupdate=now)
    applied = db.Column(db.DateTime)


class Asset(db.Model):
    __tablename__ = "ingest_asset"

    id = db.Column(db.Integer, primary_key=True)
    kind = db.Column(db.String, nullable=False, index=True)
    name = db.Column(db.String, nullable=False)
    sha = db.Column(db.String, nullable=False)
    size = db.Column(db.Integer, nullable=False, default=0)
    path = db.Column(db.String, nullable=False)
    note = db.Column(db.Text)
    user = db.Column(db.String)
    active = db.Column(db.Boolean, nullable=False, default=False)
    created = db.Column(db.DateTime, default=now)
    used = db.Column(db.DateTime)

    def json(self) -> dict:
        return {
            "id": self.id, "kind": self.kind, "name": self.name, "version": self.sha[:8], "size": self.size,
            "note": self.note or "", "user": self.user or "", "active": bool(self.active),
            "created": self.created.isoformat() if self.created else None,
            "used": self.used.isoformat() if self.used else None,
        }


class SiteEntry(db.Model):
    __tablename__ = "site_entry"

    key = db.Column(db.String, primary_key=True)
    value = db.Column(JSON)
    user = db.Column(db.String)
    updated = db.Column(db.DateTime, default=now, onupdate=now)
