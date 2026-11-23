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


def steps(action: str, options: Optional[dict] = None) -> List[str]:
    options = options or {}
    names = list(STEPS.get(action, []))
    if action == "run":
        if options.get("index") is False:
            names.remove("index")
        if options.get("lemmas"):
            names += ["lemmas", "tokens"] if "index" in names else ["lemmas"]
    return names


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
    names = steps(job.action, job.options)
    weights = [WEIGHTS.get(name, 1) for name in names]
    position = names.index(job.step) if job.step in names else -1
    done, total = job.done or 0, job.total or 0
    part = min(1.0, done / total) if total else 0.0
    if job.status == "done":
        percent = 100
    elif position < 0:
        percent = 0
    else:
        percent = min(99, int(100 * (sum(weights[:position]) + weights[position] * part) / sum(weights)))
    running = job.status == "running"
    return {
        "steps": names, "position": position + 1, "percent": percent,
        "step_percent": int(100 * part) if total else None,
        "elapsed": seconds(job.started, now if running else job.finished),
        "step_elapsed": seconds(job.stepped, now) if running else None,
        "eta": time_left(job, now) if running else None,
    }
