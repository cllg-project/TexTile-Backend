import os
import subprocess
from typing import Optional, Tuple

from . import config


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


def fetch(name: str, source: str, ref: Optional[str] = None) -> Tuple[str, Optional[str]]:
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
