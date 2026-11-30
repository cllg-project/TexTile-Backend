import argparse
import json
import os
import sys
import unicodedata

WANTED = ("lemma", "pos")


def nfkc(value):
    return unicodedata.normalize("NFKC", value)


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


class Tagger:
    def __init__(self, model, device="cpu", batch_size=16, quantize=True):
        import torch
        from pie.utils import model_spec
        from pie_extended.cli.utils import get_model, get_pipeline, get_tagger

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
        if path and "<" not in path:
            path = "<{},{}>".format(path, ",".join(task for _, tasks in model_spec(module.Models) for task in tasks))
        given = list(model_spec(path or module.Models))
        tasks = [task for task in WANTED if any(task == item.lower() for _, items in given for item in items)]
        self.tagger = get_tagger(model, batch_size=batch_size, device=device, model_path=path, quantize=quantize,
                                 cache=device == "cpu", tasks=tasks or None)
        self.iterator, self.processor = get_pipeline(model, self.tagger, space_after=False)
        self.device = device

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
    tagger = Tagger(args.model, device=args.device, batch_size=args.batch, quantize=args.quantize)
    done = 0
    with open(args.tasks, encoding="utf-8") as tasks, open(args.results, "a", encoding="utf-8") as results:
        for line in tasks:
            if not line.strip():
                continue
            task = json.loads(line)
            try:
                tokens = tagger.tag(task["text"])
            except Exception as error:
                print(f"failed {task['key']}: {error}", file=sys.stderr)
                continue
            results.write(json.dumps({"key": task["key"], "model": name, "tokens": tokens}, ensure_ascii=False) + "\n")
            results.flush()
            done += 1
    print(f"{done} texts tagged with {name} on {tagger.device}", file=sys.stderr)


if __name__ == "__main__":
    main()
