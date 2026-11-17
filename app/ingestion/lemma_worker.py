import argparse
import importlib
import json
import sys
import unicodedata


def nfkc(value):
    return unicodedata.normalize("NFKC", value)


class Tagger:
    def __init__(self, model, device="cpu", batch_size=16):
        from pie_extended.cli.utils import get_tagger
        self.tagger = get_tagger(model, batch_size=batch_size, device=device, model_path=None)
        self.iterator, self.processor = importlib.import_module(
            f"pie_extended.models.{model}.imports").get_iterator_and_processor()

    def tag(self, text):
        rows = self.tagger.tag_str(nfkc(text), iterator=self.iterator, processor=self.processor)
        return [[nfkc(r["form"]), nfkc(r["lemma"]), r.get("pos") or r.get("POS") or "_"] for r in rows]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("model")
    parser.add_argument("tasks")
    parser.add_argument("results")
    parser.add_argument("--device", default="cpu")
    args = parser.parse_args()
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
            results.write(json.dumps({"key": task["key"], "model": args.model, "tokens": tokens}, ensure_ascii=False) + "\n")
            results.flush()
            done += 1
    print(f"{done} texts tagged with {args.model}", file=sys.stderr)


if __name__ == "__main__":
    main()
