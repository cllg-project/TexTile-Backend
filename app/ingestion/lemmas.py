import glob
import hashlib
import json
import os
import re
import subprocess
import tempfile
import unicodedata
from typing import Callable, Dict, Iterable, List, Optional

from . import config

WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "lemma_worker.py")


class LemmaError(Exception):
    pass


def nfkc(value: str) -> str:
    return unicodedata.normalize("NFKC", value)


def with_refs(tokens: list, text: str, leaves: list) -> list:
    text = nfkc(text)
    ranges, cur = [], 0
    for ref, lt in leaves:
        lt = nfkc(lt)
        i = text.find(lt, cur)
        if i >= 0:
            ranges.append((i, i + len(lt), ref))
            cur = i + len(lt)
    out, cur, last = [], 0, leaves[0][0] if leaves else ""
    for form, lemma, pos in tokens:
        i = text.find(form, cur)
        if i >= 0:
            cur = i + len(form)
        ref = next((r for a, b, r in ranges if a <= i < b), last)
        last = ref
        out.append([form, lemma, pos, ref])
    return out


def stacked(tokens: list) -> str:
    return " ".join("|".join(t) for t in tokens if re.search(r"\w", t[0]))


def model_for(document: dict) -> Optional[str]:
    return config.lemma_models().get(document.get("lang") or "")


def key(model: str, text: str) -> str:
    return hashlib.sha256(f"{model}\n{text}".encode("utf-8")).hexdigest()


def cache_path(model: str, name: str) -> str:
    return config.path("lemmas", model, name[:2], f"{name}.json")


def cached(model: str, text: str) -> Optional[list]:
    try:
        with open(cache_path(model, key(model, text)), encoding="utf-8") as handle:
            return json.load(handle)
    except (OSError, ValueError):
        return None


def store(model: str, name: str, tokens: list) -> None:
    target = cache_path(model, name)
    os.makedirs(os.path.dirname(target), exist_ok=True)
    handle, temporary = tempfile.mkstemp(dir=os.path.dirname(target), suffix=".tmp")
    with os.fdopen(handle, "w", encoding="utf-8") as out:
        json.dump(tokens, out, ensure_ascii=False)
    os.replace(temporary, target)


def attach(document: dict) -> dict:
    model = model_for(document)
    tokens = cached(model, document.get("text") or "") if model else None
    if tokens:
        leaves = [(leaf["ref"], leaf["text"]) for leaf in document.get("passages") or []]
        tokens = with_refs(tokens, document["text"], leaves)
        document["tokens"] = stacked(tokens)
        document["annotations"] = [{"form": f, "lemma": l, "pos": p, "ref": r} for f, l, p, r in tokens]
    return document


def pending(documents: Iterable[dict]) -> Dict[str, Dict[str, str]]:
    tasks: Dict[str, Dict[str, str]] = {}
    for document in documents:
        model, text = model_for(document), document.get("text") or ""
        if model and text.strip() and cached(model, text) is None:
            tasks.setdefault(model, {})[key(model, text)] = text
    return tasks


def write_tasks(folder: str, tasks: Dict[str, Dict[str, str]], shard: int = 200) -> List[str]:
    os.makedirs(folder, exist_ok=True)
    files = []
    for model, items in tasks.items():
        rows = list(items.items())
        for number, start in enumerate(range(0, len(rows), shard)):
            name = os.path.join(folder, f"{model}_{number:04d}.jsonl")
            with open(name, "w", encoding="utf-8") as out:
                for name_, text in rows[start:start + shard]:
                    out.write(json.dumps({"key": name_, "text": text}, ensure_ascii=False) + "\n")
            files.append(name)
    return files


def read_results(path: str) -> int:
    count = 0
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            if not line.strip():
                continue
            row = json.loads(line)
            store(row["model"], row["key"], row["tokens"])
            count += 1
    return count


def run(tasks: Dict[str, Dict[str, str]], progress: Optional[Callable[[int, int], None]] = None, shard: int = 200):
    python = config.lemma_python()
    if not python:
        raise LemmaError("LEMMA_PYTHON is not set, lemmas need their own python environment")
    os.makedirs(config.data_dir(), exist_ok=True)
    total, done, errors, broken = sum(len(items) for items in tasks.values()), 0, [], set()
    with tempfile.TemporaryDirectory(dir=config.data_dir()) as folder:
        for name in write_tasks(folder, tasks, shard):
            model = os.path.basename(name).rsplit("_", 1)[0]
            if model in broken:
                continue
            results = name + ".out"
            try:
                finished = subprocess.run([python, WORKER, model, name, results], capture_output=True, text=True)
            except OSError as error:
                raise LemmaError(f"lemma worker cannot start: {error}")
            if os.path.exists(results):
                done += read_results(results)
            if finished.returncode != 0:
                lines = [line for line in finished.stderr.strip().splitlines() if line.strip()]
                errors.append(f"model {model} failed: {lines[-1][:300] if lines else 'no message'}")
                broken.add(model)
            if progress:
                progress(done, total)
    return done, errors


def import_results(pattern: str) -> int:
    return sum(read_results(name) for name in sorted(glob.glob(pattern)))
