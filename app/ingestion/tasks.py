import hashlib
import json
import os
import subprocess
import sys
import threading
import time
from typing import Optional

from .. import cache

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
MAX = int(os.getenv("TASKS_MAX", "2"))
STALE = int(os.getenv("TASKS_STALE_SECONDS", "3600"))
KEEP = int(os.getenv("TASKS_KEEP", "400"))


def folder() -> str:
    return os.path.join(cache.disk_cache.directory, "tasks")


def path(name: str, ext: str) -> str:
    return os.path.join(folder(), f"{name}.{ext}")


def named(kind: str, *parts) -> str:
    return kind + "-" + hashlib.sha1(json.dumps(parts, sort_keys=True, default=str).encode()).hexdigest()[:24]


def read(name: str) -> Optional[dict]:
    try:
        with open(path(name, "json"), encoding="utf-8") as handle:
            return json.load(handle)
    except (OSError, ValueError):
        return None


def write(name: str, value: dict) -> None:
    os.makedirs(folder(), exist_ok=True)
    temporary = path(name, f"{os.getpid()}.{threading.get_ident()}.tmp")
    with open(temporary, "w", encoding="utf-8") as handle:
        json.dump(value, handle, ensure_ascii=False)
    os.replace(temporary, path(name, "json"))
    evict()


def evict() -> None:
    try:
        entries = [entry for entry in os.scandir(folder()) if entry.name.endswith(".json") and "-" in entry.name]
    except OSError:
        return
    if len(entries) <= KEEP:
        return
    for entry in sorted(entries, key=lambda item: item.stat().st_mtime)[:len(entries) - KEEP]:
        for ext in ("json", "db", "log"):
            try:
                os.remove(path(entry.name[:-5], ext))
            except OSError:
                pass


def alive(name: str) -> bool:
    lock = path(name, "lock")
    try:
        age = time.time() - os.stat(lock).st_mtime
        with open(lock, encoding="utf-8") as handle:
            pid = int(handle.read().strip() or 0)
    except (OSError, ValueError):
        return os.path.exists(lock)
    if age < STALE and pid:
        try:
            os.kill(pid, 0)
            return True
        except ProcessLookupError:
            pass
        except PermissionError:
            return True
    elif age < 30:
        return True
    release(name)
    return False


def release(name: str) -> None:
    try:
        os.remove(path(name, "lock"))
    except OSError:
        pass


def running() -> int:
    try:
        names = [entry.name[:-5] for entry in os.scandir(folder()) if entry.name.endswith(".lock")]
    except OSError:
        return 0
    return sum(1 for name in names if alive(name))


def start(name: str, *args: str) -> bool:
    if alive(name):
        return True
    os.makedirs(folder(), exist_ok=True)
    if running() >= MAX:
        return False
    try:
        handle = os.open(path(name, "lock"), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        return True
    try:
        with open(path(name, "log"), "w", encoding="utf-8") as log:
            process = subprocess.Popen([sys.executable, "-m", "flask", "--app", "app", "ingest", "task", name, *args], cwd=ROOT,
                                       stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        os.write(handle, str(process.pid).encode())
    except OSError:
        os.close(handle)
        release(name)
        return False
    os.close(handle)
    threading.Thread(target=process.wait, daemon=True).start()
    return True
