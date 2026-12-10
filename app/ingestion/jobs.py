import fcntl
import json
import os
import time
import traceback
from collections import defaultdict
from contextlib import contextmanager
from statistics import median
from typing import Dict, List, Optional

from dapytains.app.database import db
from sqlalchemy import func
from sqlalchemy.exc import SQLAlchemyError

from . import config, pipeline
from .models import Job, now


ACTIONS = ("run", "check", "index", "lemmas", "remove", "refresh")
STATUSES = ("queued", "running", "done", "failed", "cancelled")
NO_BANNER = ("check", "refresh", "lemmas")
LANES = ("main", "lemmas")


def lane_of(action: str) -> str:
    return "lemmas" if action == "lemmas" else "main"


class Busy(Exception):
    pass


def lock_name(lane: str = "main") -> str:
    return "lock" if lane == "main" else f"lock-{lane}"


def lock_path(lane: str = "main") -> str:
    os.makedirs(config.data_dir(), exist_ok=True)
    return config.path(lock_name(lane))


@contextmanager
def lock(lane: str = "main"):
    handle = open(lock_path(lane), "a")
    try:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise Busy("another ingestion is running" if lane == "main" else "another lemma job is running")
        yield
    finally:
        handle.close()


def busy(lane: str = "main") -> bool:
    if not os.path.exists(config.path(lock_name(lane))):
        return False
    try:
        with lock(lane):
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


def refresh_corpus(corpus: str, nodes) -> Job:
    nodes = sorted(set(nodes))
    waiting = Job.query.filter_by(action="refresh", corpus=corpus, status="queued").order_by(Job.id).first()
    if waiting is not None:
        known = (waiting.options or {}).get("nodes")
        if known is not None:
            waiting.options = {"nodes": sorted(set(known) | set(nodes))}
            db.session.commit()
        return waiting
    return enqueue(corpus, "refresh", {"nodes": nodes})


def follow(item: dict, after: int) -> Job:
    options = item.get("options") or {}
    for same in Job.query.filter_by(corpus=item.get("corpus"), action=item["action"], status="queued").order_by(Job.id):
        if {key: value for key, value in (same.options or {}).items() if key != "after"} == options:
            return same
    return enqueue(item.get("corpus"), item["action"], {**options, "after": after})


def run_action(job: Job, callback) -> dict:
    options = job.options or {}
    if job.action == "run":
        return pipeline.run(
            job.corpus, ref=options.get("ref"), workers=options.get("workers"), force=bool(options.get("force")),
            index=options.get("index", True), with_lemmas=options.get("lemmas"), callback=callback)
    if job.action == "check":
        return pipeline.check(job.corpus, ref=options.get("ref"), callback=callback)
    if job.action == "index":
        return pipeline.index(job.corpus, full=bool(options.get("rebuild")), workers=options.get("workers"), callback=callback)
    if job.action == "lemmas" and options.get("try"):
        return pipeline.try_model(options["try"], options.get("text") or "", callback=callback)
    if job.action == "lemmas":
        return pipeline.tag(job.corpus, callback=callback, tagging=not options.get("stored"), again=bool(options.get("again")),
                            outdated=bool(options.get("outdated")))
    if job.action == "refresh":
        return pipeline.refresh(options.get("nodes"), callback=callback, name=job.corpus)
    return pipeline.remove(job.corpus, callback=callback)


def close_stale(lane: str = "main") -> None:
    for job in Job.query.filter_by(status="running"):
        if lane_of(job.action) != lane:
            continue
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

    lane = lane_of(job.action)
    with lock(lane):
        close_stale(lane)
        claimed = Job.query.filter_by(id=job_id, status="queued").update(
            {"status": "running", "started": now(), "error": None}, synchronize_session=False)
        db.session.commit()
        job = db.session.get(Job, job_id)
        if not claimed:
            return job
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
        queued = []
        for item in ((report or {}).get("next") or []) if not failure else []:
            queued.append(follow(item, job.id).id)
        if queued:
            job.report = {**(job.report or {}), "queued": queued}
            db.session.commit()
    return job


def cancel(job_id: int) -> bool:
    done = Job.query.filter_by(id=job_id, status="queued").update({"status": "cancelled", "finished": now()}, synchronize_session=False)
    db.session.commit()
    return bool(done)


def listing(job_id: Optional[int] = None, corpus: Optional[str] = None, action: Optional[str] = None,
            statuses: Optional[List[str]] = None, page: int = 1, size: int = 20, oldest: bool = False) -> dict:
    query = Job.query
    if job_id is not None:
        query = query.filter(Job.id == job_id)
    if corpus:
        query = query.filter(Job.corpus == corpus)
    if action:
        query = query.filter(Job.action == action)
    if statuses:
        query = query.filter(Job.status.in_(statuses))
    total = query.count()
    rows = query.order_by(Job.id.asc() if oldest else Job.id.desc()).offset((page - 1) * size).limit(size).all()
    return {"jobs": [row.json() for row in rows], "total": total, "page": page, "size": size}


def spread(values: List[int]) -> dict:
    if not values:
        return {"average": None, "median": None, "longest": None}
    return {"average": round(sum(values) / len(values)), "median": round(median(values)), "longest": max(values)}


def stats(steps_of: int = 20) -> dict:
    rows = db.session.query(Job.id, Job.corpus, Job.action, Job.status, Job.created, Job.started, Job.finished).all()
    groups: Dict[tuple, dict] = defaultdict(lambda: {"jobs": 0, "statuses": defaultdict(int), "took": [], "waits": [], "last": None})
    months: Dict[str, dict] = defaultdict(lambda: {"jobs": 0, "failed": 0})
    for row in rows:
        for key in ((row.corpus or "", row.action), (row.corpus or "", ""), ("", row.action), ("", "")):
            group = groups[key]
            group["jobs"] += 1
            group["statuses"][row.status] += 1
            if row.status == "done" and row.started and row.finished:
                group["took"].append(max(0, int((row.finished - row.started).total_seconds())))
            if row.started and row.created:
                group["waits"].append(max(0, int((row.started - row.created).total_seconds())))
            seen = row.finished or row.started or row.created
            if seen and (group["last"] is None or seen > group["last"]):
                group["last"] = seen
        if row.created:
            month = months[row.created.strftime("%Y-%m")]
            month["jobs"] += 1
            month["failed"] += int(row.status == "failed")

    def shown(group: dict) -> dict:
        took = group["took"]
        return {"jobs": group["jobs"], **{name: group["statuses"].get(name, 0) for name in STATUSES}, **spread(took),
                "busy": sum(took), "wait": round(sum(group["waits"]) / len(group["waits"])) if group["waits"] else None,
                "last": group["last"].isoformat() if group["last"] else None}

    corpora = sorted({key[0] for key in groups if key[0]})
    steps = {}
    for name in corpora:
        found = db.session.query(func.json_extract(Job.report, "$.seconds")).filter(
            Job.corpus == name, Job.action == "run", Job.status == "done").order_by(Job.id.desc()).limit(steps_of).all()
        spent: Dict[str, List[int]] = defaultdict(list)
        for (seconds,) in found:
            for step, value in (json.loads(seconds) if seconds else {}).items():
                if isinstance(value, (int, float)):
                    spent[step].append(value)
        if spent:
            steps[name] = {step: round(sum(values) / len(values)) for step, values in spent.items()}
    return {
        "total": shown(groups[("", "")]),
        "corpora": [{"corpus": name, **shown(groups[(name, "")]),
                     "actions": {action: shown(groups[(name, action)]) for action in ACTIONS if (name, action) in groups},
                     "steps": steps.get(name, {})} for name in corpora],
        "actions": [{"action": action, **shown(groups[("", action)])} for action in ACTIONS if ("", action) in groups],
        "months": [{"month": key, **value} for key, value in sorted(months.items())[-12:]],
    }


def waiting(lane: Optional[str] = None):
    query = Job.query.filter_by(status="queued").order_by(Job.id)
    if lane == "main":
        query = query.filter(Job.action != "lemmas")
    elif lane == "lemmas":
        query = query.filter(Job.action == "lemmas")
    return query


def run_next(lane: Optional[str] = None, listener=None, told=None) -> Optional[Job]:
    for job in waiting(lane).limit(20):
        if not busy(lane_of(job.action)):
            if told:
                told(job, False)
            done = execute(job, listener)
            if told:
                told(done, True)
            return done
    return None


def work(poll: float = 5, once: bool = False, lane: Optional[str] = None, listener=None, told=None) -> None:
    for name in ([lane] if lane else LANES):
        try:
            with lock(name):
                close_stale(name)
        except Busy:
            pass
    while True:
        try:
            job = run_next(lane, listener, told)
        except Busy:
            job = None
        if once and job is None:
            return
        if job is None:
            db.session.remove()
            time.sleep(poll)


def status() -> dict:
    try:
        live = {lane: busy(lane) for lane in LANES}
        running = [job for job in Job.query.filter_by(status="running").order_by(Job.id.desc()) if live[lane_of(job.action)]]
        queued = Job.query.filter_by(status="queued").count()
    except SQLAlchemyError:
        db.session.rollback()
        return {"staging": False, "job": None, "queued": 0}
    changing = next((job for job in running if job.action not in NO_BANNER), None)
    shown = changing or (running[0] if running else None)
    if shown is not None and changing is None and (shown.options or {}).get("after"):
        parent = db.session.get(Job, shown.options["after"])
        shown = parent if parent is not None and parent.status == "done" else shown
    out = {"staging": changing is not None, "job": shown.json() if shown else None, "queued": queued}
    if len(running) > 1:
        out["jobs"] = [job.json() for job in running]
    return out
