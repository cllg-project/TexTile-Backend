import hashlib
import json
from typing import Iterable, Optional


def file_sha(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while chunk := handle.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def combine(*parts: Optional[str]) -> str:
    digest = hashlib.sha256()
    for part in parts:
        digest.update((part or "").encode("utf-8"))
        digest.update(b"\0")
    return digest.hexdigest()


def files_sha(paths: Iterable[str], extra: Optional[dict] = None) -> str:
    parts = [file_sha(path) for path in paths]
    if extra:
        parts.append(json.dumps(extra, sort_keys=True))
    return combine(*parts)


def name_sha(value: str) -> str:
    return hashlib.sha1(value.encode("utf-8")).hexdigest()
