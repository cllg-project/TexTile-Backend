import hmac
import os
import tempfile
from functools import wraps

from flask import Blueprint, jsonify, request
from werkzeug.utils import secure_filename

from dapytains.app.database import db

from . import catalog, config, jobs, pipeline
from .models import Corpus, Job, Text
from .preview import preview

blueprint = Blueprint("ingestion", __name__, url_prefix="/ingestion")
MAX_UPLOAD = 30 * 1024 * 1024


def message(text: str, code: int):
    return jsonify({"message": text}), code


def admin(view):
    @wraps(view)
    def wrapper(*args, **kwargs):
        expected = config.token()
        if not expected:
            return message("the ingestion admin is off, set INGEST_TOKEN to turn it on", 403)
        header = request.headers.get("Authorization", "")
        given = header[7:] if header.startswith("Bearer ") else request.headers.get("X-Ingest-Token", "")
        if not hmac.compare_digest(given.encode("utf-8"), expected.encode("utf-8")):
            return message("wrong or missing token", 401)
        try:
            return view(*args, **kwargs)
        except (pipeline.IngestError, catalog.CatalogError) as error:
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
    missing = [key for key in ("name", "source", "catalog") if not data.get(key)]
    if missing:
        return message(f"missing: {', '.join(missing)}", 400)
    corpus = pipeline.save_corpus(
        data["name"], data["source"], data["catalog"], kind=data.get("kind") or "internal", ref=data.get("ref"),
        xsl=data.get("xsl") or [], params=data.get("params") or {}, rank=data.get("rank"), only=data.get("only"))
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
    return jsonify(jobs.enqueue(data.get("corpus"), "lemmas").json()), 202


@blueprint.get("/jobs")
@admin
def jobs_route():
    limit = min(200, max(1, request.args.get("limit", 20, type=int)))
    rows = Job.query.order_by(Job.id.desc()).limit(limit).all()
    return jsonify({"jobs": [row.json() for row in rows]})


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
    return jsonify({"titles": catalog.shared_titles()})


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
        return jsonify(preview(path, corpus))


def chunks_route():
    resource = request.args.get("resource")
    if not resource:
        return message("Resource parameter was not provided", 400)
    row = Text.query.filter(Text.identifier == resource, Text.state.isnot(None)).first()
    if row is None or row.chunks is None:
        return message(f"No chunk known for `{resource}`", 404)
    return jsonify({"resource": resource, "lang": row.lang, "total": len(row.chunks), "chunks": row.chunks})


def add_routes(app) -> None:
    app.register_blueprint(blueprint)
    app.add_url_rule("/chunks/", "chunks_route", chunks_route)
