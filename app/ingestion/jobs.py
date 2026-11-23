import fcntl
import os
import time
import traceback
from contextlib import contextmanager
from typing import Optional

from dapytains.app.database import db
from sqlalchemy.exc import SQLAlchemyError

from . import config, pipeline
from .models import Job, now


ACTIONS = ("run", "check", "index", "lemmas", "remove", "refresh")
NO_BANNER = ("check", "refresh")


class Busy(Exception):
    pass


def lock_path() -> str:
    os.makedirs(config.data_dir(), exist_ok=True)
    return config.path("lock")


@contextmanager
def lock():
    handle = open(lock_path(), "a")
    try:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise Busy("another ingestion is running")
        yield
    finally:
        handle.close()


def busy() -> bool:
    if not os.path.exists(config.path("lock")):
        return False
    try:
        with lock():
            return False
    except Busy:
        return True


def enqueue(corpus: Optional[str], action: str = "run", options: Optional[dict] = None) -> Job:
    if action not in ACTIONS:
        raise pipeline.IngestError(f"unknown action: {action}")
    if corpus:
        pipeline.get_corpus(corpus)
    same = Job.query.filter_by(corpus=corpus, action=action, status="queued").order_by(Job.id).first()
    if same is not None and (same.options or {}) == (options or {}):
        return same
    job = Job(corpus=corpus, action=action, options=options or {})
    db.session.add(job)
    db.session.commit()
    return job


def refresh_later(nodes) -> Job:
    nodes = sorted(set(nodes))
    waiting = Job.query.filter_by(action="refresh", status="queued").order_by(Job.id).first()
    if waiting is not None:
        known = (waiting.options or {}).get("nodes")
        if known is None:
            return waiting
        waiting.options = {"nodes": sorted(set(known) | set(nodes))}
        db.session.commit()
        return waiting
    return enqueue(None, "refresh", {"nodes": nodes})


def run_action(job: Job, callback) -> dict:
    options = job.options or {}
    if job.action == "run":
        return pipeline.run(
            job.corpus, ref=options.get("ref"), workers=options.get("workers"), force=bool(options.get("force")),
            index=options.get("index", True), with_lemmas=bool(options.get("lemmas")), callback=callback)
    if job.action == "check":
        return pipeline.check(job.corpus, ref=options.get("ref"), callback=callback)
    if job.action == "index":
        return pipeline.index(job.corpus, full=bool(options.get("rebuild")), workers=options.get("workers"), callback=callback)
    if job.action == "lemmas":
        return pipeline.tag(job.corpus, callback=callback, tagging=not options.get("stored"))
    if job.action == "refresh":
        return pipeline.refresh(options.get("nodes"), callback=callback)
    return pipeline.remove(job.corpus, callback=callback)


def close_stale() -> None:
    for job in Job.query.filter_by(status="running"):
        job.status, job.error, job.finished = "failed", "interrupted", now()
    db.session.commit()


def execute(job: Job, listener=None) -> Job:
    job_id = job.id

    def callback(step: str, done: int, total: int, report: Optional[dict] = None) -> None:
        current = db.session.get(Job, job_id)
        if current.step != step:
            current.stepped = current.moved = now()
        elif current.done != done:
            current.moved = now()
        current.step, current.done, current.total = step, done, total
        if report is not None:
            current.report = report
        db.session.commit()
        if listener:
            listener(step, done, total)

    with lock():
        close_stale()
        job = db.session.get(Job, job_id)
        job.status, job.started, job.error = "running", now(), None
        db.session.commit()
        try:
            report = run_action(job, callback)
            failure = "; ".join(report.get("errors") or []) or None
        except Exception as error:
            db.session.rollback()
            report = None
            failure = f"{type(error).__name__}: {error}"
            if not isinstance(error, (pipeline.IngestError, Busy)):
                failure += "\n" + traceback.format_exc()[-1500:]
        job = db.session.get(Job, job_id)
        job.status, job.error, job.finished = ("failed" if failure else "done"), failure, now()
        if report is not None:
            job.report = report
        if not failure:
            job.done = job.total
        db.session.commit()
    return job


def run_next() -> Optional[Job]:
    job = Job.query.filter_by(status="queued").order_by(Job.id).first()
    return execute(job) if job else None


def work(poll: float = 5, once: bool = False) -> None:
    try:
        with lock():
            close_stale()
    except Busy:
        pass
    while True:
        try:
            job = run_next()
        except Busy:
            job = None
        if once and job is None:
            return
        if job is None:
            db.session.remove()
            time.sleep(poll)


def status() -> dict:
    try:
        running = Job.query.filter_by(status="running").order_by(Job.id.desc()).first() if busy() else None
        queued = Job.query.filter_by(status="queued").count()
    except SQLAlchemyError:
        db.session.rollback()
        return {"staging": False, "job": None, "queued": 0}
    changing = running is not None and running.action not in NO_BANNER
    return {"staging": changing, "job": running.json() if running else None, "queued": queued}
