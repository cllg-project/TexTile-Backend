import hashlib
import os
import shutil
import subprocess
import zipfile
from typing import List, Optional, Tuple

from . import config
from .manifest import file_sha


class SourceError(Exception):
    pass


def is_url(source: str) -> bool:
    return "://" in source or source.startswith("git@")


def git(args, cwd: Optional[str] = None, timeout: int = 3600) -> str:
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
    try:
        done = subprocess.run(["git", *args], cwd=cwd, env=env, capture_output=True, text=True, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise SourceError(f"git {args[0]} failed: {error}")
    if done.returncode != 0:
        raise SourceError(f"git {args[0]} failed: {done.stderr.strip()[-400:]}")
    return done.stdout.strip()


def head(folder: str) -> Optional[str]:
    if not os.path.exists(os.path.join(folder, ".git")):
        return None
    try:
        return git(["rev-parse", "HEAD"], cwd=folder)
    except SourceError:
        return None


def checkout(url: str, folder: str, ref: Optional[str]) -> None:
    if not os.path.isdir(os.path.join(folder, ".git")):
        os.makedirs(folder, exist_ok=True)
        git(["init", "-q"], cwd=folder)
        git(["remote", "add", "origin", url], cwd=folder)
    else:
        git(["remote", "set-url", "origin", url], cwd=folder)
    try:
        git(["fetch", "-q", "--depth", "1", "origin", ref or "HEAD"], cwd=folder)
        git(["checkout", "-q", "-f", "--detach", "FETCH_HEAD"], cwd=folder)
    except SourceError:
        if not ref:
            raise
        shallow = git(["rev-parse", "--is-shallow-repository"], cwd=folder) == "true"
        git(["fetch", "-q", "--tags", *(["--unshallow"] if shallow else []), "origin"], cwd=folder)
        git(["checkout", "-q", "-f", "--detach", ref], cwd=folder)
    git(["clean", "-q", "-fd"], cwd=folder)


def zip_path(name: str) -> str:
    return config.path("uploads", f"{name}.zip")


def clean_name(name: str) -> List[str]:
    return [part for part in name.replace("\\", "/").split("/") if part not in ("", ".")]


def members(archive: zipfile.ZipFile) -> List[zipfile.ZipInfo]:
    found, total = [], 0
    for info in archive.infolist():
        name = info.filename.replace("\\", "/")
        parts = clean_name(name)
        if info.is_dir() or not parts or parts[0] == "__MACOSX" or any(part.startswith(".") for part in parts):
            continue
        if name.startswith("/") or ".." in parts or ":" in parts[0]:
            raise SourceError(f"unsafe path in the zip: {name[:200]}")
        total += info.file_size
        found.append(info)
    if total > config.max_unzipped():
        raise SourceError("the zip is too big once unpacked")
    return found


def check_zip(path: str) -> dict:
    if not zipfile.is_zipfile(path):
        raise SourceError("the file is not a zip")
    try:
        with zipfile.ZipFile(path) as archive:
            items = members(archive)
            broken = archive.testzip()
    except (zipfile.BadZipFile, OSError) as error:
        raise SourceError(f"the zip cannot be read: {error}")
    if broken:
        raise SourceError(f"the zip is damaged at {broken[:200]}")
    xml = sum(1 for item in items if item.filename.lower().endswith(".xml"))
    if not xml:
        raise SourceError("no xml file in the zip")
    return {"files": len(items), "xml": xml, "size": os.path.getsize(path)}


def store_zip(name: str, stream, current: Optional[str] = None) -> dict:
    os.makedirs(config.path("uploads"), exist_ok=True)
    part = zip_path(name) + ".part"
    digest, size = hashlib.sha256(), 0
    try:
        with open(part, "wb") as out:
            while chunk := stream.read(1024 * 1024):
                size += len(chunk)
                if size > config.max_zip():
                    raise SourceError("the zip is too big")
                digest.update(chunk)
                out.write(chunk)
        info = check_zip(part)
    except BaseException:
        if os.path.exists(part):
            os.remove(part)
        raise
    sha = digest.hexdigest()
    os.replace(part, zip_path(name))
    with open(zip_path(name) + ".sha", "w", encoding="utf-8") as handle:
        handle.write(sha)
    return {**info, "sha": sha, "same": current == f"zip:{sha}"}


def zip_sha(name: str) -> Optional[str]:
    path = zip_path(name)
    try:
        with open(path + ".sha", encoding="utf-8") as handle:
            sha = handle.read().strip()
        if sha and os.path.getmtime(path + ".sha") >= os.path.getmtime(path):
            return sha
    except OSError:
        pass
    if not os.path.isfile(path):
        return None
    sha = file_sha(path)
    with open(path + ".sha", "w", encoding="utf-8") as handle:
        handle.write(sha)
    return sha


def prefix_of(names: List[str]) -> str:
    tops = {name.split("/", 1)[0] for name in names}
    if len(tops) == 1 and all("/" in name for name in names):
        return tops.pop() + "/"
    return ""


def unpack(name: str) -> Tuple[str, str]:
    path = zip_path(name)
    if not os.path.isfile(path):
        raise SourceError("no zip uploaded yet for this corpus")
    sha = file_sha(path)
    folder = config.path("sources", name)
    marker = os.path.join(folder, ".zip-sha")
    if os.path.isfile(marker):
        with open(marker, encoding="utf-8") as handle:
            if handle.read().strip() == sha:
                return folder, f"zip:{sha}"
    work = folder + ".new"
    shutil.rmtree(work, ignore_errors=True)
    try:
        with zipfile.ZipFile(path) as archive:
            items = members(archive)
            prefix = prefix_of(["/".join(clean_name(item.filename)) for item in items])
            for item in items:
                parts = clean_name("/".join(clean_name(item.filename))[len(prefix):])
                target = os.path.join(work, *parts)
                os.makedirs(os.path.dirname(target), exist_ok=True)
                with archive.open(item) as source, open(target, "wb") as out:
                    shutil.copyfileobj(source, out)
        with open(os.path.join(work, ".zip-sha"), "w", encoding="utf-8") as handle:
            handle.write(sha)
    except (zipfile.BadZipFile, OSError) as error:
        shutil.rmtree(work, ignore_errors=True)
        raise SourceError(f"the zip cannot be unpacked: {error}")
    shutil.rmtree(folder, ignore_errors=True)
    os.replace(work, folder)
    return folder, f"zip:{sha}"


def fetch(name: str, source: str, ref: Optional[str] = None) -> Tuple[str, Optional[str]]:
    if source == config.UPLOAD:
        if ref:
            raise SourceError("a ref needs a git url as source, an uploaded zip has none")
        return unpack(name)
    if is_url(source):
        folder = config.path("sources", name)
        checkout(source, folder, ref)
        return folder, head(folder)
    folder = os.path.abspath(os.path.expanduser(source))
    if not os.path.isdir(folder):
        raise SourceError(f"source folder not found: {folder}")
    if ref:
        raise SourceError("a ref needs a git url as source, for a local repo use file:///path/to/repo")
    return folder, head(folder)
