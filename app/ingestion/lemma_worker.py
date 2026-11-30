import argparse
import glob
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unicodedata
from importlib.metadata import PackageNotFoundError, version

WANTED = ("lemma", "pos")
PACKAGES = ("pie-extended", "papie", "torch")
SPACY = ("spacy", "spacy-transformers", "transformers")
PAPIE = "papie:"
SNAPSHOT = re.compile(r"/snapshots/([0-9a-f]{40})(?:/|$)")


def nfkc(value):
    return unicodedata.normalize("NFKC", value)


def installed(name):
    try:
        return version(name)
    except (PackageNotFoundError, ValueError):
        return None


def digest(path):
    found = hashlib.sha256()
    with open(path, "rb") as handle:
        while chunk := handle.read(1024 * 1024):
            found.update(chunk)
    return found.hexdigest()


def ready(model):
    from pie_extended.cli.utils import ensure_files, get_model, missing_files

    if missing_files(get_model(model)):
        ensure_files(model)


def converted(path):
    folder = path[:-len(".tar")] + ".papie"
    if os.path.isdir(folder):
        return folder
    work = tempfile.mkdtemp(dir=os.path.dirname(path))
    try:
        subprocess.run([sys.executable, "-m", "papie.scripts.convert_papie", path, "--out", work], check=True, stdout=subprocess.DEVNULL)
        ckpt = glob.glob(os.path.join(work, "*.ckpt"))[0]
        subprocess.run([sys.executable, "-m", "papie.cli", "export-model", "--ckpt", ckpt, "--out", os.path.join(work, "model")],
                       check=True, stdout=subprocess.DEVNULL)
        os.replace(os.path.join(work, "model"), folder)
    finally:
        shutil.rmtree(work, ignore_errors=True)
    return folder


def heads(folder):
    with open(os.path.join(folder, "config.json"), encoding="utf-8") as handle:
        tasks = json.load(handle)["tasks"]
    return [name for name, item in tasks.items() if name != "lm" and item.get("target", True)]


def uploaded(spec):
    if spec.get("path"):
        return spec["path"]
    parts = []
    for item in spec["files"]:
        folder = converted(item["path"])
        parts.append(f"<{PAPIE}{folder},{','.join(item.get('tasks') or heads(folder))}>")
    return "".join(parts)


def pinned(models, revisions):
    from pie_extended.papie import parse
    from pie_extended.spec import model_spec

    parts = []
    for path, tasks in model_spec(models):
        if path.startswith(PAPIE) and parse(path)[0] in revisions:
            repo, variant, _ = parse(path)
            path = f"{PAPIE}{repo}{'#' + variant if variant else ''}@{revisions[repo]}"
        parts.append(f"<{path},{','.join(tasks)}>")
    return "".join(parts)


def annotators(tagger):
    found = []
    for engine, _ in getattr(tagger, "engines", []):
        annotator = getattr(engine, "annotator", None)
        if annotator is not None:
            found += list(annotator.annotators.values()) if hasattr(annotator, "annotators") else [annotator]
    return found


def revision_of(engine):
    if getattr(engine, "revision", None):
        return engine.revision
    annotator = getattr(engine, "annotator", None)
    if annotator is not None:
        for item in annotator.annotators.values() if hasattr(annotator, "annotators") else [annotator]:
            match = SNAPSHOT.search(str(getattr(item, "folder", "") or ""))
            if match:
                return match.group(1)
    return getattr(getattr(getattr(engine, "model", None), "config", None), "_commit_hash", None)


def engines(tagger, used):
    out = []
    for path, tasks in used:
        item = {"name": path.split("@")[0] if path.startswith(PAPIE) else path, "tasks": list(tasks)}
        local = path[len(PAPIE):]
        if path.startswith(PAPIE) and os.path.isdir(local):
            source = local[:-len(".papie")] + ".tar"
            item["name"] = os.path.basename(source)
            if os.path.isfile(source):
                item["sha256"] = digest(source)
        elif ":" not in path and installed(path):
            item["version"] = installed(path)
        out.append(item)
    for item, (engine, _) in zip(out, getattr(tagger, "engines", [])):
        commit = revision_of(engine)
        if commit and "sha256" not in item:
            item["revision"] = commit
    return out


class Tagger:
    def __init__(self, model, name=None, device="cpu", batch_size=16, quantize=True, cache=True):
        import torch
        from pie_extended.cli.utils import get_model, get_pipeline, get_tagger, resolve_tasks
        from pie_extended.spec import model_spec

        path = None
        if model.endswith(".json"):
            with open(model, encoding="utf-8") as handle:
                spec = json.load(handle)
            model = spec["base"]
            ready(model)
            path = uploaded(spec) if spec.get("path") or spec.get("files") else pinned(get_model(model).Models, spec.get("revisions") or {})
        else:
            ready(model)
        if device.startswith("cuda") and not torch.cuda.is_available():
            print("no gpu found, tagging on the cpu", file=sys.stderr)
            device = "cpu"
        module = get_model(model)
        backend = getattr(module, "Backend", "composite")
        if path and "<" not in path:
            path = "<{},{}>".format(path, ",".join(task for _, tasks in model_spec(module.Models) for task in tasks))
        given = list(model_spec(path or module.Models))
        tasks = [task for task in WANTED if any(task == item.lower() for _, items in given for item in items)]
        self.tagger = get_tagger(model, batch_size=batch_size, device=device, model_path=path, quantize=quantize, tasks=tasks or None)
        self.iterator, self.processor = get_pipeline(model, self.tagger, space_after=False)
        self.device = device
        found = annotators(self.tagger)
        cached = bool(cache and device == "cpu" and found)
        for annotator in found if cached else []:
            annotator.model.enable_cache()
        used = resolve_tasks(model, tasks, given)[1] if tasks else given
        desc = getattr(module, "DESC", None)
        names = PACKAGES + (() if all(path.startswith(PAPIE) for path, _ in used) else SPACY)
        self.about = {
            "model": name or model, "base": model, "backend": backend, "outputs": tasks,
            "title": desc.title if desc else model, "lang": desc.lang if desc else "",
            "authors": list(desc.authors) if desc else [], "link": desc.link if desc else "",
            "engines": engines(self.tagger, used),
            "packages": {item: installed(item) for item in names if installed(item)},
            "device": device, "quantize": any(getattr(item, "quantized", False) for item in found), "cache": cached,
            "batch": batch_size,
        }
        self.sig = hashlib.sha256(json.dumps(self.about, sort_keys=True).encode("utf-8")).hexdigest()[:12]

    def tag(self, text):
        rows = self.tagger.tag_str(nfkc(text), iterator=self.iterator, processor=self.processor)
        return [[nfkc(r["form"]), nfkc(r.get("lemma") or r["form"]), r.get("pos") or r.get("POS") or "_"] for r in rows]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("model")
    parser.add_argument("tasks")
    parser.add_argument("results")
    parser.add_argument("--name", default=None)
    parser.add_argument("--device", default="cpu")
    parser.add_argument("--threads", type=int, default=0)
    parser.add_argument("--nice", type=int, default=0)
    parser.add_argument("--batch", type=int, default=16)
    parser.add_argument("--no-quantize", dest="quantize", action="store_false")
    parser.add_argument("--no-cache", dest="cache", action="store_false")
    args = parser.parse_args()
    if args.nice and hasattr(os, "nice"):
        os.nice(args.nice)
    if args.threads:
        import torch

        torch.set_num_threads(args.threads)
    name = args.name or args.model
    tagger = Tagger(args.model, name, device=args.device, batch_size=args.batch, quantize=args.quantize, cache=args.cache)
    done = 0
    with open(args.tasks, encoding="utf-8") as tasks, open(args.results, "a", encoding="utf-8") as results:
        results.write(json.dumps({"about": tagger.about, "model": name, "by": tagger.sig}, ensure_ascii=False) + "\n")
        for line in tasks:
            if not line.strip():
                continue
            task = json.loads(line)
            try:
                tokens = tagger.tag(task["text"])
            except Exception as error:
                print(f"failed {task['key']}: {error}", file=sys.stderr)
                continue
            results.write(json.dumps({"key": task["key"], "model": name, "tokens": tokens, "by": tagger.sig}, ensure_ascii=False) + "\n")
            results.flush()
            done += 1
    print(f"{done} texts tagged with {name} on {tagger.device}", file=sys.stderr)


if __name__ == "__main__":
    main()
