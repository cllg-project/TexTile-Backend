import argparse
import importlib
import json
import os
import sys
import unicodedata


def nfkc(value):
    return unicodedata.normalize("NFKC", value)


LEAN = ("grc", "frm", "dum", "occ_cont", "osp")


def lean(model):
    from pie.utils import model_spec
    from pie_extended.cli.utils import get_model

    if model not in LEAN:
        return None
    kept = [(path, tasks) for path, tasks in model_spec(get_model(model).Models) if {task.lower() for task in tasks} & {"lemma", "pos"}]
    return "".join(f"<{path},{','.join(tasks)}>" for path, tasks in kept) or None


def builtin(model, device, batch_size):
    from pie_extended.cli.utils import check, download, get_addons, get_tagger

    if not check(model):
        for _ in download(model):
            pass
        get_addons(model)
    tagger = get_tagger(model, batch_size=batch_size, device=device, model_path=lean(model))
    return tagger, importlib.import_module(f"pie_extended.models.{model}.imports").get_iterator_and_processor()


def uploaded(spec, device, batch_size):
    from pie.models import BaseModel
    from pie_extended.tagger import ExtensibleTagger

    tagger = ExtensibleTagger(device=device, batch_size=batch_size)
    for item in spec["files"]:
        tasks = item.get("tasks") or list(BaseModel.load(item["path"]).label_encoder.tasks)
        tagger.add_model(item["path"], *tasks)
    return tagger, importlib.import_module(f"pie_extended.models.{spec['base']}.imports").get_iterator_and_processor()


class Tagger:
    def __init__(self, model, device="cpu", batch_size=16):
        if model.endswith(".json"):
            with open(model, encoding="utf-8") as handle:
                self.tagger, (self.iterator, self.processor) = uploaded(json.load(handle), device, batch_size)
        else:
            self.tagger, (self.iterator, self.processor) = builtin(model, device, batch_size)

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
    args = parser.parse_args()
    if args.nice and hasattr(os, "nice"):
        os.nice(args.nice)
    if args.threads:
        import torch

        torch.set_num_threads(args.threads)
    name = args.name or args.model
    tagger = Tagger(args.model, device=args.device)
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
    print(f"{done} texts tagged with {name}", file=sys.stderr)


if __name__ == "__main__":
    main()
