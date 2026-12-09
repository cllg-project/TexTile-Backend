import glob
import hashlib
import json
import os
import re
import subprocess
import tempfile
import time
import unicodedata
from typing import Callable, Dict, Iterable, List, Optional, Tuple

from . import config

WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "lemma_worker.py")
TOOLS = ("pie-extended", "papie", "torch", "ikelos", "grecy", "spacy")
PROBE = """import json, sys
from importlib.metadata import PackageNotFoundError, version
found = {}
for name in sys.argv[1:]:
    try:
        found[name] = version(name)
    except PackageNotFoundError:
        pass
print(json.dumps(found))"""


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


def model_for(document: dict, keys: Optional[Dict[str, str]] = None) -> Optional[str]:
    return (config.lemma_models() if keys is None else keys).get(document.get("lang") or "")


def key(model: str, text: str) -> str:
    return hashlib.sha256(f"{model}\n{text}".encode("utf-8")).hexdigest()


def cache_path(model: str, name: str) -> str:
    return config.path("lemmas", model, name[:2], f"{name}.json")


def entry(model: str, text: str) -> Tuple[Optional[list], Optional[str]]:
    try:
        with open(cache_path(model, key(model, text)), encoding="utf-8") as handle:
            found = json.load(handle)
    except (OSError, ValueError):
        return None, None
    if isinstance(found, dict):
        return found.get("tokens"), found.get("by")
    return found, None


def cached(model: str, text: str) -> Optional[list]:
    return entry(model, text)[0]


def store(model: str, name: str, tokens: list, by: Optional[str] = None) -> None:
    target = cache_path(model, name)
    os.makedirs(os.path.dirname(target), exist_ok=True)
    handle, temporary = tempfile.mkstemp(dir=os.path.dirname(target), suffix=".tmp")
    with os.fdopen(handle, "w", encoding="utf-8") as out:
        json.dump({"tokens": tokens, "by": by} if by else tokens, out, ensure_ascii=False)
    os.replace(temporary, target)


def attach(document: dict, keys: Optional[Dict[str, str]] = None, seen: Optional[set] = None) -> dict:
    model = model_for(document, keys)
    tokens, by = entry(model, document.get("text") or "") if model else (None, None)
    if tokens and by and seen is not None:
        seen.add(by)
    if tokens:
        leaves = [(leaf["ref"], leaf["text"]) for leaf in document.get("passages") or []]
        tokens = with_refs(tokens, document["text"], leaves)
        document["tokens"] = stacked(tokens)
        document["annotations"] = [{"form": f, "lemma": l, "pos": p, "ref": r} for f, l, p, r in tokens]
    return document


def pending(documents: Iterable[dict], keys: Optional[Dict[str, str]] = None, again: bool = False) -> Dict[str, Dict[str, str]]:
    tasks: Dict[str, Dict[str, str]] = {}
    for document in documents:
        model, text = model_for(document, keys), document.get("text") or ""
        if model and text.strip() and (again or cached(model, text) is None):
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


def count_lines(path: str) -> int:
    try:
        with open(path, encoding="utf-8") as handle:
            return sum(1 for line in handle if line.startswith('{"key"') and line.endswith("\n"))
    except OSError:
        return 0


def read_results(path: str) -> int:
    from .taggers import remember

    count = 0
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            if not line.strip():
                continue
            row = json.loads(line)
            if "about" in row:
                remember(row["by"], row["model"], row["about"])
                continue
            store(row["model"], row["key"], row["tokens"], row.get("by"))
            count += 1
    return count


def available() -> bool:
    return bool(config.lemma_python())


def probe() -> Dict[str, str]:
    if not available():
        return {}
    try:
        done = subprocess.run([config.lemma_python(), "-c", PROBE, *TOOLS], capture_output=True, text=True, timeout=120, check=True)
        return json.loads(done.stdout)
    except (OSError, subprocess.SubprocessError, ValueError):
        return {}


def note_packages() -> Dict[str, str]:
    found = probe()
    target = config.path("lemmas.json")
    if found:
        os.makedirs(os.path.dirname(target), exist_ok=True)
        with open(target + ".part", "w", encoding="utf-8") as out:
            json.dump({"packages": found, "at": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime())}, out)
        os.replace(target + ".part", target)
    return found


def noted() -> dict:
    try:
        with open(config.path("lemmas.json"), encoding="utf-8") as handle:
            return json.load(handle)
    except (OSError, ValueError):
        return {}


def run(tasks: Dict[str, Dict[str, str]], progress: Optional[Callable[[int, int], None]] = None, shard: int = 200,
        specs: Optional[Dict[str, dict]] = None):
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
            target = model
            if model in (specs or {}):
                target = os.path.join(folder, f"{model}.json")
                with open(target, "w", encoding="utf-8") as out:
                    json.dump(specs[model], out)
            command = [python, WORKER, target, name, results, "--name", model, "--device", config.lemma_device(),
                       "--nice", str(config.lemma_nice()), "--batch", str(config.lemma_batch())]
            command += ["--threads", str(config.lemma_threads())] if config.lemma_threads() else []
            command += [] if config.lemma_quantize() else ["--no-quantize"]
            with open(results + ".log", "w+", encoding="utf-8") as log:
                try:
                    process = subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=log, text=True)
                except OSError as error:
                    raise LemmaError(f"lemma worker cannot start: {error}")
                while process.poll() is None:
                    time.sleep(2)
                    if progress:
                        progress(done + count_lines(results), total)
                log.seek(0)
                said = log.read()
            if os.path.exists(results):
                done += read_results(results)
            if process.returncode != 0:
                lines = [line for line in said.strip().splitlines() if line.strip()]
                errors.append(f"model {model} failed: {lines[-1][:300] if lines else 'no message'}")
                broken.add(model)
            if progress:
                progress(done, total)
    return done, errors


def import_results(pattern: str) -> int:
    return sum(read_results(name) for name in sorted(glob.glob(pattern)))
