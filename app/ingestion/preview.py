import os
import shutil
import tempfile
import threading
from itertools import islice
from typing import Optional

from . import assets, config, export, prepare, sources
from .models import Corpus
from .pipeline import IngestError, stylesheet_paths
from .prepare import prepare_text

LOCK = threading.Lock()


def corpus_folder(corpus: Corpus) -> str:
    if sources.is_url(corpus.source) or corpus.source == config.UPLOAD:
        return config.path("sources", corpus.name)
    return os.path.abspath(os.path.expanduser(corpus.source))


def table_of_contents(nav: dict, sample: int = 8) -> list:
    trees = []
    for name, references in nav["references"].items():
        trees.append({
            "tree": name, "default": name == nav["default_tree"], "top": len(references),
            "units": len(nav["paths"].get(name) or {}),
            "first": [{"ref": unit["identifier"], "type": unit.get("citeType")} for unit in references[:sample]],
        })
    return sorted(trees, key=lambda tree: not tree["default"])


def preview(path: str, corpus: Optional[Corpus] = None, chunks: int = 2) -> dict:
    if not os.path.isfile(path):
        raise IngestError(f"file not found: {path}")
    folder = tempfile.mkdtemp(prefix="preview-")
    LOCK.acquire()
    prepare.reset()
    export.reset()
    try:
        xsl = stylesheet_paths(corpus, corpus_folder(corpus)) if corpus is not None else []
        target = os.path.join(folder, "tei", os.path.basename(path))
        result = prepare_text({
            "identifier": os.path.basename(path), "source": path, "target": target, "xsl": xsl,
            "params": (corpus.params or {}) if corpus is not None else {}, "keep": True,
            "rng": assets.path("rng"), "sch": assets.path("sch"), "timeout": config.text_timeout(),
            "auto_cite": config.auto_cite_words(),
        })
        out = {
            "file": os.path.basename(path), "status": result["status"], "messages": result["messages"],
            "warnings": result["warnings"], "adapted": [os.path.basename(item) for item in xsl],
            "trees": [], "chunks": [],
        }
        if result["nav"]:
            out["trees"] = table_of_contents(result["nav"])
            out["lang"] = result["nav"].get("lang") or ""
            out["chunks"] = sample_chunks(target, out["lang"], chunks)
        return out
    finally:
        prepare.reset()
        export.reset()
        LOCK.release()
        shutil.rmtree(folder, ignore_errors=True)


def sample_chunks(path: str, lang: str, count: int) -> list:
    from dapytains.tei.document import Document

    from .export import chunk_documents, stylesheets

    sty = stylesheets(assets.path("html"), assets.path("text"), assets.path("elastic"))
    doc = Document(path, sty.proc)
    base = {"corpus": "preview", "author": {}, "work": {}, "edition": {}, "text_title": os.path.basename(path)}
    found = []
    try:
        for item in islice(chunk_documents(doc, base, "preview", sty, lang=lang), count):
            info = item["document"]["chunk"]
            found.append({
                "start": info["start"], "end": info["end"], "title": info.get("title") or "", "of": info["of"],
                "size": info["size"], "unit": info["size_unit"], "warnings": info.get("warnings") or [],
                "text": item["document"].get("text") or "", "html": item["html"] or "",
            })
    except Exception as error:
        found.append({"error": f"{type(error).__name__}: {str(error)[:300]}"})
    return found
