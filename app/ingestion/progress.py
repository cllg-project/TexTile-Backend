from datetime import datetime
from typing import List, Optional

STEPS = {
    "run": ["fetch", "scan", "validate", "catalog", "chunks", "index"],
    "check": ["fetch", "scan"],
    "index": ["chunks", "index"],
    "lemmas": ["lemmas", "tokens"],
    "remove": ["catalog", "index"],
    "refresh": ["chunks", "index"],
}
WEIGHTS = {"fetch": 3, "scan": 2, "validate": 10, "catalog": 5, "chunks": 60, "index": 20, "lemmas": 80, "tokens": 10}
QUIET = 10


def steps(action: str, options: Optional[dict] = None, lemmas: bool = False) -> List[str]:
    options = options or {}
    names = list(STEPS.get(action, []))
    if action == "run" and options.get("index") is False:
        names.remove("index")
    if action == "run" and lemmas and "index" in names:
        names.append("lemmas")
    if action == "lemmas" and options.get("try"):
        names = ["lemmas"]
    return names


def planned(job) -> bool:
    options = job.options or {}
    if job.action != "run" or options.get("index") is False:
        return False
    if job.status in ("done", "failed"):
        return bool(follow_of(job))
    if options.get("lemmas") is not None:
        return bool(options["lemmas"])
    from .models import Corpus

    corpus = Corpus.query.filter_by(name=job.corpus).first()
    return bool(corpus and corpus.lemmas)


def follow_of(job):
    from dapytains.app.database import db
    from .models import Job

    for key in (getattr(job, "report", None) or {}).get("queued") or []:
        found = db.session.get(Job, key)
        if found is not None and found.action == "lemmas":
            return found
    return None


def seconds(start: Optional[datetime], end: Optional[datetime]) -> Optional[int]:
    if start is None or end is None:
        return None
    return max(0, int((end - start).total_seconds()))


def time_left(job, now: datetime) -> Optional[int]:
    done, total = job.done or 0, job.total or 0
    if not (job.stepped and job.moved and 0 < done < total):
        return None
    pace = max(0.0, (job.moved - job.stepped).total_seconds()) / done
    quiet = max(0.0, (now - job.moved).total_seconds())
    if quiet > max(QUIET, 5 * pace):
        return None
    left = pace * (total - done) - quiet
    return int(left) if left >= 1 else None


def progress(job, now: datetime) -> dict:
    names = steps(job.action, job.options, planned(job))
    weights = [WEIGHTS.get(name, 1) for name in names]
    position = names.index(job.step) if job.step in names else -1
    done, total = job.done or 0, job.total or 0
    part = min(1.0, done / total) if total else 0.0
    after = follow_of(job) if job.action == "run" and job.status == "done" else None
    waiting = after is not None and after.status in ("queued", "running")
    if waiting:
        position = names.index("lemmas")
        part = (after.done or 0) / after.total if after.status == "running" and after.step == "lemmas" and after.total else 0.0
        done, total = (after.done or 0, after.total or 0) if after.status == "running" else (0, 0)
    if job.status == "done" and not waiting:
        percent = 100
    elif position < 0:
        percent = 0
    else:
        percent = min(99, int(100 * (sum(weights[:position]) + weights[position] * part) / sum(weights)))
    running = job.status == "running"
    out = {
        "steps": names, "position": position + 1, "percent": percent,
        "step_percent": int(100 * part) if total else None,
        "elapsed": seconds(job.started, now if running else job.finished),
        "step_elapsed": seconds(job.stepped, now) if running else None,
        "eta": time_left(job, now) if running else None,
    }
    if after is not None:
        live = after.status == "running"
        out["follow"] = {
            "id": after.id, "status": after.status, "step": after.step, "done": after.done or 0, "total": after.total or 0,
            "error": after.error, "elapsed": seconds(after.started, now if live else after.finished),
            "eta": time_left(after, now) if live else None,
        }
    if waiting:
        out.update({"phase": "lemmas", "step": "lemmas", "done": done, "total": total,
                    "eta": out["follow"]["eta"], "step_elapsed": seconds(after.stepped, now) if after.status == "running" else None})
    return out
