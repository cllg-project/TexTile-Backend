import hmac
import os
import tempfile
from collections import Counter
from functools import wraps
from typing import Optional

from flask import Blueprint, Response, jsonify, request
from werkzeug.utils import secure_filename

from dapytains.app.database import db
from dapytains.processor import get_processor, saxon_thread

from . import assets, catalog, changes, config, edits, jobs, lemmas, pipeline, sources, stopwords, taggers
from .models import Corpus, Job, Text
from .preview import preview

blueprint = Blueprint("ingestion", __name__, url_prefix="/ingestion")
MAX_UPLOAD = 30 * 1024 * 1024


def message(text: str, code: int):
    return jsonify({"message": text}), code


def admin(view):
    @wraps(view)
    def wrapper(*args, **kwargs):
        from ..accounts.auth import can, current_user

        user = current_user()
        if user is not None and not can(user, "corpus"):
            return message("your account cannot manage the corpora", 403)
        if user is None:
            expected = config.token()
            header = request.headers.get("Authorization", "")
            given = header[7:] if header.startswith("Bearer ") else request.headers.get("X-Ingest-Token", "")
            if not given:
                return message("sign in first", 401)
            if not expected or not hmac.compare_digest(given.encode("utf-8"), expected.encode("utf-8")):
                return message("sign in again, the session is over or the token is wrong", 401)
        try:
            return view(*args, **kwargs)
        except (pipeline.IngestError, catalog.CatalogError, edits.EditError, sources.SourceError, taggers.ModelError,
                assets.AssetError) as error:
            db.session.rollback()
            return message(str(error), 400)
    return wrapper


@blueprint.get("/status")
def status_route():
    return jsonify(jobs.status())


@blueprint.get("/corpora")
@admin
def corpora_route():
    return jsonify({"corpora": [pipeline.summary(corpus) for corpus in Corpus.query.order_by(Corpus.rank, Corpus.id)]})


@blueprint.post("/corpora")
@admin
def save_corpus_route():
    data = request.get_json(silent=True) or {}
    missing = [key for key in ("name", "source") if not data.get(key)]
    if missing:
        return message(f"missing: {', '.join(missing)}", 400)
    corpus = pipeline.save_corpus(
        data["name"], data["source"], data.get("catalog") or "", kind=data.get("kind") or "internal", ref=data.get("ref"),
        xsl=data.get("xsl") or [], params=data.get("params") or {}, rank=data.get("rank"), only=data.get("only"),
        with_lemmas=bool(data["lemmas"]) if "lemmas" in data else None, models=data.get("models") if "models" in data else None)
    return jsonify(pipeline.summary(corpus))


@blueprint.get("/corpora/<name>")
@admin
def corpus_route(name):
    return jsonify(pipeline.summary(pipeline.get_corpus(name)))


@blueprint.delete("/corpora/<name>")
@admin
def remove_corpus_route(name):
    return jsonify(jobs.enqueue(name, "remove").json()), 202


@blueprint.post("/corpora/<name>/check")
@admin
def check_route(name):
    data = request.get_json(silent=True) or {}
    options = {"ref": data["ref"]} if data.get("ref") else {}
    return jsonify(jobs.enqueue(name, "check", options).json()), 202


@blueprint.post("/corpora/<name>/run")
@admin
def run_route(name):
    data = request.get_json(silent=True) or {}
    options = {key: data[key] for key in ("ref", "force", "index", "lemmas", "workers") if key in data}
    return jsonify(jobs.enqueue(name, "run", options).json()), 202


@blueprint.post("/corpora/<name>/upload")
@admin
def upload_route(name):
    corpus = pipeline.get_corpus(name)
    if corpus.source != config.UPLOAD:
        return message("this corpus reads its texts from its source, not from a zip", 400)
    upload = request.files.get("file")
    if upload is None or not upload.filename:
        return message("missing: file", 400)
    if (request.content_length or 0) > config.max_zip() + 1024 * 1024:
        return message("the zip is too big", 413)
    info = sources.store_zip(corpus.name, upload.stream, corpus.commit)
    then = request.form.get("then") or "check"
    job = jobs.enqueue(corpus.name, then, {}) if then in ("check", "run") and not info["same"] else None
    return jsonify({**info, "job": job.json() if job else None}), 202 if job else 200


def lemma_options(data: dict) -> Optional[dict]:
    return {key: True for key in ("again", "outdated") if data.get(key)} or None


@blueprint.post("/corpora/<name>/lemmas")
@admin
def corpus_lemmas_route(name):
    options = lemma_options(request.get_json(silent=True) or {})
    return jsonify(jobs.enqueue(pipeline.get_corpus(name).name, "lemmas", options).json()), 202


@blueprint.put("/corpora/<name>/models")
@admin
def corpus_models_route(name):
    corpus = pipeline.get_corpus(name)
    taggers.use(corpus, request.get_json(silent=True) or {})
    return jsonify({"corpus": pipeline.summary(corpus), "outdated": taggers.outdated(corpus)})


@blueprint.post("/corpora/<name>/keep")
@admin
def keep_route(name):
    corpus = pipeline.get_corpus(name)
    langs = (request.get_json(silent=True) or {}).get("langs")
    taggers.keep(corpus, langs if isinstance(langs, list) else None)
    return jsonify({"corpus": pipeline.summary(corpus), "outdated": taggers.outdated(corpus)})


@blueprint.get("/models")
@admin
def models_route():
    langs = sorted({row[0] for row in db.session.query(Text.lang).filter(Text.state.isnot(None), Text.lang.isnot(None)).distinct() if row[0]})
    return jsonify({"models": taggers.catalogue(), "chosen": taggers.chosen(), "languages": langs, "bases": sorted(taggers.BUILTIN),
                    "outdated": taggers.outdated(), "installed": lemmas.noted()})


@blueprint.post("/models")
@admin
def save_model_route():
    uploads = [item for item in request.files.getlist("file") if item and item.filename]
    tasks = request.form.getlist("tasks")
    files = [(item.filename, item.stream, taggers.clean_tasks(tasks[number]) if number < len(tasks) else [])
             for number, item in enumerate(uploads)]
    row = taggers.save(request.form.get("name"), request.form.get("lang"), request.form.get("base"), files, request.form.get("note") or "",
                       request.form.get("path") or "")
    return jsonify(row.json())


@blueprint.delete("/models/<name>")
@admin
def remove_model_route(name):
    taggers.remove(name)
    return jsonify({"ok": True})


@blueprint.get("/taggers")
@admin
def taggers_route():
    return jsonify({"taggers": taggers.runs()})


@blueprint.put("/models/chosen")
@admin
def choose_models_route():
    return jsonify({"chosen": taggers.set_defaults(request.get_json(silent=True) or {}), "outdated": taggers.outdated()})


@blueprint.post("/models/<name>/try")
@admin
def try_model_route(name):
    if taggers.key_of(name) is None:
        return message(f"unknown model: {name}", 400)
    text = " ".join(str((request.get_json(silent=True) or {}).get("text") or "").split())[:2000]
    if not text:
        return message("give a short text to tag", 400)
    return jsonify(jobs.enqueue(None, "lemmas", {"try": name, "text": text}).json()), 202


@blueprint.get("/corpora/<name>/texts")
@admin
def texts_route(name):
    corpus = pipeline.get_corpus(name)
    query = Text.query.filter_by(corpus_id=corpus.id)
    if request.args.get("status"):
        query = query.filter(Text.status == request.args["status"])
    page = max(1, request.args.get("page", 1, type=int))
    size = min(200, max(1, request.args.get("size", 50, type=int)))
    total = query.count()
    rows = query.order_by(Text.identifier).offset((page - 1) * size).limit(size).all()
    return jsonify({"total": total, "page": page, "size": size, "texts": [row.json() for row in rows]})


@blueprint.post("/index")
@admin
def index_route():
    data = request.get_json(silent=True) or {}
    job = jobs.enqueue(data.get("corpus"), "index", {"rebuild": bool(data.get("rebuild"))})
    return jsonify(job.json()), 202


@blueprint.post("/lemmas")
@admin
def lemmas_route():
    data = request.get_json(silent=True) or {}
    return jsonify(jobs.enqueue(data.get("corpus"), "lemmas", lemma_options(data)).json()), 202


@blueprint.get("/jobs")
@admin
def jobs_route():
    size = min(200, max(1, request.args.get("size", request.args.get("limit", 20, type=int), type=int)))
    statuses = [item for item in (request.args.get("status") or "").split(",") if item in jobs.STATUSES]
    return jsonify(jobs.listing(job_id=request.args.get("id", type=int), corpus=request.args.get("corpus") or None,
                                action=request.args.get("action") or None, statuses=statuses,
                                page=max(1, request.args.get("page", 1, type=int)), size=size,
                                oldest=request.args.get("order") == "oldest"))


@blueprint.get("/jobs/stats")
@admin
def job_stats_route():
    return jsonify(jobs.stats())


@blueprint.post("/jobs/<int:job_id>/cancel")
@admin
def cancel_job_route(job_id):
    job = db.session.get(Job, job_id)
    if job is None:
        return message("unknown job", 404)
    if not jobs.cancel(job_id):
        return message("this job is no longer waiting", 409)
    return jsonify(db.session.get(Job, job_id).json())


@blueprint.get("/jobs/<int:job_id>")
@admin
def job_route(job_id):
    job = db.session.get(Job, job_id)
    if job is None:
        return message("unknown job", 404)
    return jsonify(job.json(full=True))


@blueprint.get("/titles")
@admin
def titles_route():
    found = catalog.shared_titles(limit=100000, q=request.args.get("q", ""))
    size = min(500, max(1, request.args.get("size", 200, type=int)))
    return jsonify({"titles": found[:size], "total": len(found)})


@blueprint.put("/titles")
@admin
def pick_title_route():
    data = request.get_json(silent=True) or {}
    if not data.get("identifier"):
        return message("missing: identifier", 400)
    collection = catalog.pick_title(data["identifier"], (data.get("title") or "").strip() or None)
    db.session.commit()
    job = jobs.enqueue(None, "index")
    return jsonify({"identifier": collection.identifier, "title": collection.title, "job": job.id})


@blueprint.get("/nodes")
@admin
def nodes_route():
    size = min(100, max(1, request.args.get("size", 20, type=int)))
    return jsonify(edits.search(request.args.get("q", ""), request.args.get("kind", ""),
                                max(1, request.args.get("page", 1, type=int)), size))


def node_view(identifier: str) -> dict:
    return {**edits.detail(identifier), **changes.extras(identifier)}


@blueprint.get("/node")
@admin
def node_route():
    if not request.args.get("id"):
        return message("missing: id", 400)
    return jsonify(node_view(request.args["id"]))


@blueprint.put("/node")
@admin
def save_node_route():
    identifier = request.args.get("id")
    data = request.get_json(silent=True) or {}
    if not identifier:
        return message("missing: id", 400)
    parents = data.get("parents") or {}
    if data.get("stage"):
        changes.stage(identifier, data.get("fields") or {}, data.get("drop") or [], parents)
        db.session.commit()
        return jsonify({**node_view(identifier), "staged": True})
    before = edits.fields_of(catalog.current_data(edits.find(identifier)))
    edits.save(identifier, data.get("fields") or {}, data.get("drop") or [])
    if any(parents.get(key) for key in ("add", "remove", "reset")):
        edits.move(identifier, parents.get("add") or [], parents.get("remove") or [], parents.get("reset") or [])
    db.session.commit()
    job = jobs.refresh_later([identifier])
    scope = changes.Scope()
    changes.log_saved(identifier, before, edits.fields_of(catalog.current_data(edits.find(identifier))), "api", job, scope)
    for key, want in (("add", True), ("remove", False), ("reset", None)):
        for other in parents.get(key) or []:
            changes.log(identifier, "parent", "api", job, scope, target=other, value={"want": want})
    db.session.commit()
    return jsonify({**node_view(identifier), "job": job.id})


@blueprint.post("/node")
@admin
def create_node_route():
    data = request.get_json(silent=True) or {}
    made = changes.create(data.get("identifier") or "", data.get("title") or "", data.get("parent") or None)
    db.session.commit()
    return jsonify(node_view(made.identifier)), 201


@blueprint.delete("/node")
@admin
def remove_node_route():
    if not request.args.get("id"):
        return message("missing: id", 400)
    changes.remove(request.args["id"])
    db.session.commit()
    return jsonify({"removed": request.args["id"]})


@blueprint.get("/tree")
@admin
def tree_route():
    if request.args.get("path"):
        return jsonify({"path": changes.tree_path(request.args["path"])})
    start = max(0, request.args.get("start", 0, type=int))
    limit = min(500, max(1, request.args.get("limit", 200, type=int)))
    return jsonify(changes.tree(request.args.get("parent", ""), start, limit, request.args.get("with", "")))


@blueprint.get("/changes")
@admin
def changes_route():
    state = request.args.get("state", "pending")
    limit = min(1000, max(1, request.args.get("limit", 300, type=int)))
    return jsonify(changes.listing("pending" if state == "pending" else "done", limit))


@blueprint.post("/changes/apply")
@admin
def apply_changes_route():
    data = request.get_json(silent=True) or {}
    return jsonify(changes.apply(data.get("ids") or None))


@blueprint.post("/changes/cancel")
@admin
def cancel_changes_route():
    data = request.get_json(silent=True) or {}
    if not data.get("ids"):
        return message("missing: ids", 400)
    return jsonify({"cancelled": changes.cancel(data["ids"])})


@blueprint.get("/edits")
@admin
def edits_route():
    return jsonify({"edits": edits.overview()})


@blueprint.get("/metadata.csv")
@admin
def metadata_export_route():
    text = edits.export(request.args.get("root") or None)
    return Response(text, mimetype="text/csv", headers={"Content-Disposition": "attachment; filename=metadata.csv"})


@blueprint.post("/metadata")
@admin
def metadata_import_route():
    upload = request.files.get("file")
    if upload is None:
        return message("missing: file", 400)
    raw = upload.read(MAX_UPLOAD + 1)
    if len(raw) > MAX_UPLOAD:
        return message("the file is too big", 413)
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = raw.decode("latin-1")
    found = edits.plan(text)
    planned = found.pop("changes")
    if request.form.get("dry") in ("1", "true", "yes") or found.get("error"):
        return jsonify({**found, "applied": False})
    before = {identifier: edits.fields_of(catalog.current_data(edits.find(identifier))) for identifier in planned}
    done = edits.apply(planned)
    db.session.commit()
    job = jobs.refresh_later(done) if done else None
    scope = changes.Scope()
    for identifier in done:
        changes.log_saved(identifier, before[identifier], edits.fields_of(catalog.current_data(edits.find(identifier))), "csv", job, scope)
    db.session.commit()
    return jsonify({**found, "applied": True, "nodes": len(done), "job": job.id if job else None})


@blueprint.post("/preview")
@admin
def preview_route():
    upload = request.files.get("file")
    if upload is None or not upload.filename:
        return message("missing: file", 400)
    if (request.content_length or 0) > MAX_UPLOAD:
        return message("the file is too big", 413)
    corpus = pipeline.get_corpus(request.form["corpus"]) if request.form.get("corpus") else None
    with tempfile.TemporaryDirectory(prefix="upload-") as folder:
        path = os.path.join(folder, secure_filename(upload.filename) or "text.xml")
        upload.save(path)
        # preview runs Saxon in a request thread: one Saxon user at a time, thread attached
        with saxon_thread():
            return jsonify(preview(path, corpus))


@blueprint.get("/assets")
@admin
def assets_route():
    return jsonify({"files": assets.listing(), "corpora": assets.corpora()})


@blueprint.get("/assets/<kind>/<ident>")
@admin
def asset_route(kind, ident):
    return Response(assets.content(kind, ident), mimetype=assets.TYPES.get(kind, "application/xml"))


@blueprint.post("/assets/<kind>")
@admin
def save_asset_route(kind):
    if (request.content_length or 0) > 2 * assets.MAX_SIZE:
        return message("the file is too big", 413)
    upload = request.files.get("file")
    if upload is not None and upload.filename:
        data, name, note, then = upload.read(assets.MAX_SIZE + 1), upload.filename, request.form.get("note"), request.form.get("use")
    else:
        body = request.get_json(silent=True) or {}
        data, name, note, then = str(body.get("content") or "").encode("utf-8"), body.get("name"), body.get("note"), body.get("use")
    with saxon_thread(), get_processor() as processor:
        row = assets.store(kind, name or "", data, note or "", changes.actor()[1], processor)
    if then in (True, "1", "true", "yes", "on"):
        row = assets.use(kind, row.id)
    return jsonify(row.json()), 201


def rerun_options(name: str) -> dict:
    corpus = pipeline.get_corpus(name)
    return {"ref": corpus.commit} if sources.is_url(corpus.source) and corpus.commit else {}


@blueprint.post("/assets/<kind>/<ident>/use")
@admin
def use_asset_route(kind, ident):
    data = request.get_json(silent=True) or {}
    row = assets.use(kind, ident)
    queued = []
    if data.get("run") and assets.AFTER[kind] == "run":
        queued = [jobs.enqueue(name, "run", rerun_options(name)).json() for name in assets.corpora()]
    return jsonify({"kind": kind, "active": row.json() if row is not None else None, "after": assets.AFTER[kind], "jobs": queued})


@blueprint.post("/assets/<kind>/<ident>/try")
@admin
def try_asset_route(kind, ident):
    data = request.get_json(silent=True) or {}
    identifier = (data.get("text") or "").strip()
    if not identifier and kind not in assets.PLAIN:
        return message("missing: text", 400)
    try:
        with saxon_thread(), get_processor() as processor:
            return jsonify(assets.attempt(kind, ident, identifier, processor))
    except assets.AssetError:
        raise
    except Exception as error:
        return message(f"{type(error).__name__}: {assets.first_error(error)}", 400)


@blueprint.delete("/assets/<kind>/<ident>")
@admin
def remove_asset_route(kind, ident):
    assets.remove(kind, ident)
    return jsonify({"removed": True})


def chunks_route():
    resource = request.args.get("resource")
    if not resource:
        return message("Resource parameter was not provided", 400)
    row = Text.query.filter(Text.identifier == resource, Text.state.isnot(None)).first()
    if row is None or row.chunks is None:
        return message(f"No chunk known for `{resource}`", 404)
    return jsonify({"resource": resource, "lang": row.lang, "total": len(row.chunks), "chunks": row.chunks})


def corpus_langs() -> list:
    from .texts import shape

    return [lang for lang, _ in Counter(lang for lang in shape().text_langs.values() if lang).most_common()]


@blueprint.get("/stopwords")
@admin
def stopwords_route():
    return jsonify(stopwords.listing(corpus_langs()))


@blueprint.put("/stopwords/<lang>")
@admin
def save_stopwords_route(lang):
    try:
        stopwords.save(lang, (request.get_json(silent=True) or {}).get("words"))
    except ValueError as error:
        return message(str(error), 400)
    return jsonify(stopwords.listing(corpus_langs()))


@blueprint.get("/stopwords/<lang>/frequent")
@admin
def frequent_stopwords_route(lang):
    from . import counts

    size = min(200, max(1, request.args.get("size", 50, type=int)))
    found = counts.stats("lang:" + lang)
    if found.get("pending"):
        return jsonify({"lang": lang, "pending": True, "words": found.get("words") or 0}), 202
    if found.get("failed"):
        return message(found["failed"], 500)
    top = counts.unstopped(found, set(), size)
    return jsonify({"lang": lang, "forms": top["tokenTop"], "lemmas": top["lemmaTop"], "tokens": found.get("tokens") or 0,
                    "texts": found.get("texts") or 0, "stale": bool(found.get("stale"))})


@blueprint.post("/stopwords/apply")
@admin
def apply_stopwords_route():
    stopwords.apply()
    return jsonify(stopwords.listing(corpus_langs()))


@blueprint.post("/stopwords/discard")
@admin
def discard_stopwords_route():
    stopwords.discard()
    return jsonify(stopwords.listing(corpus_langs()))


def add_routes(app) -> None:
    from .audience import blueprint as audience
    from .site import blueprint as site
    from .texts import blueprint as texts

    app.register_blueprint(blueprint)
    app.register_blueprint(texts)
    app.register_blueprint(site)
    app.register_blueprint(audience)
    app.add_url_rule("/chunks/", "chunks_route", chunks_route)
