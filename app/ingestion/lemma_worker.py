import argparse
import hashlib
import json
import os
import sys
import unicodedata
from importlib.metadata import PackageNotFoundError, version

WANTED = ("lemma", "pos")
PACKAGES = ("pie-extended", "papie", "torch")
SPACY = ("spacy", "spacy-transformers", "transformers")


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
    from pie_extended.cli.utils import download, get_addons, get_model
    from pie_extended.utils import get_path

    module = get_model(model)
    if getattr(module, "Backend", "pie") != "pie" or all(os.path.exists(get_path(model, item.name)) for item in module.DOWNLOADS):
        return
    for _ in download(model):
        pass
    get_addons(model)


def uploaded(spec):
    if spec.get("path"):
        return spec["path"]
    from pie.models import BaseModel

    parts = []
    for item in spec["files"]:
        tasks = item.get("tasks") or list(BaseModel.load(item["path"]).label_encoder.tasks)
        parts.append(f"<{item['path']},{','.join(tasks)}>")
    return "".join(parts)


def engines(tagger, used):
    out = []
    for path, tasks in used:
        item = {"name": path if ":" in path else os.path.basename(path), "tasks": list(tasks)}
        if os.path.isfile(path):
            item["sha256"] = digest(path)
        elif installed(path):
            item["version"] = installed(path)
        out.append(item)
    for item, (engine, _) in zip(out, getattr(tagger, "engines", [])):
        commit = getattr(getattr(getattr(engine, "model", None), "config", None), "_commit_hash", None)
        if commit:
            item["revision"] = commit
    return out


class Tagger:
    def __init__(self, model, name=None, device="cpu", batch_size=16, quantize=True):
        import torch
        from pie.utils import model_spec
        from pie_extended.cli.utils import get_model, get_pipeline, get_tagger, resolve_tasks

        path = None
        if model.endswith(".json"):
            with open(model, encoding="utf-8") as handle:
                spec = json.load(handle)
            model, path = spec["base"], uploaded(spec)
        else:
            ready(model)
        if device.startswith("cuda") and not torch.cuda.is_available():
            print("no gpu found, tagging on the cpu", file=sys.stderr)
            device = "cpu"
        module = get_model(model)
        backend = getattr(module, "Backend", "pie")
        if path and "<" not in path:
            path = "<{},{}>".format(path, ",".join(task for _, tasks in model_spec(module.Models) for task in tasks))
        given = list(model_spec(path or module.Models))
        tasks = [task for task in WANTED if any(task == item.lower() for _, items in given for item in items)]
        self.tagger = get_tagger(model, batch_size=batch_size, device=device, model_path=path, quantize=quantize,
                                 cache=device == "cpu", tasks=tasks or None)
        self.iterator, self.processor = get_pipeline(model, self.tagger, space_after=False)
        self.device = device
        used = resolve_tasks(model, tasks, given)[1] if tasks else given
        desc = getattr(module, "DESC", None)
        names = PACKAGES + (SPACY if backend != "pie" else ())
        self.about = {
            "model": name or model, "base": model, "backend": backend, "outputs": tasks,
            "title": desc.title if desc else model, "lang": desc.lang if desc else "",
            "authors": list(desc.authors) if desc else [], "link": desc.link if desc else "",
            "engines": engines(self.tagger, used),
            "packages": {item: installed(item) for item in names if installed(item)},
            "device": device, "quantize": bool(quantize and device == "cpu" and backend == "pie"), "batch": batch_size,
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
    args = parser.parse_args()
    if args.nice and hasattr(os, "nice"):
        os.nice(args.nice)
    if args.threads:
        import torch

        torch.set_num_threads(args.threads)
    name = args.name or args.model
    tagger = Tagger(args.model, name, device=args.device, batch_size=args.batch, quantize=args.quantize)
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
