import os
import shutil
import signal
import threading
import time
from contextlib import contextmanager
from typing import Dict, List, Optional

from .validation import Validator

_tools: Dict[str, object] = {}


class TooLong(BaseException):
    pass


@contextmanager
def time_limit(seconds: int):
    usable = seconds and hasattr(signal, "setitimer") and threading.current_thread() is threading.main_thread()
    if not usable:
        yield
        return

    def stop(signum, frame):
        raise TooLong(f"stopped after {seconds} s")

    previous = signal.signal(signal.SIGALRM, stop)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def reset() -> None:
    _tools.clear()


def processor():
    if "processor" not in _tools:
        from saxonche import PySaxonProcessor
        _tools["processor"] = PySaxonProcessor(license=False)
    return _tools["processor"]


def validator(rng: Optional[str], sch: Optional[str]) -> Validator:
    key = f"validator|{rng}|{sch}"
    if key not in _tools:
        _tools[key] = Validator(processor(), rng, sch)
    return _tools[key]


def stylesheet(path: str):
    key = f"xsl|{path}"
    if key not in _tools:
        _tools[key] = processor().new_xslt30_processor().compile_stylesheet(stylesheet_file=path)
    return _tools[key]


def adapt(source: str, target: str, stylesheets: List[str], params: Optional[dict] = None) -> None:
    os.makedirs(os.path.dirname(target), exist_ok=True)
    if not stylesheets:
        shutil.copyfile(source, target)
        return
    proc, text = processor(), None
    for path in stylesheets:
        executable = stylesheet(path)
        executable.clear_parameters()
        for name, value in (params or {}).items():
            executable.set_parameter(name, proc.make_string_value(str(value)))
        if text is None:
            text = executable.transform_to_string(source_file=source)
        else:
            text = executable.transform_to_string(xdm_node=proc.parse_xml(xml_text=text))
        if not text:
            raise ValueError(f"{os.path.basename(path)} gave an empty result")
    with open(target, "w", encoding="utf-8") as handle:
        handle.write(text)


def navigation(path: str) -> dict:
    from dapytains.app.navigation import generate_paths
    from dapytains.tei.document import Document

    document = Document(path, processor=processor())
    if not document.citeStructure:
        return {"error": "no refsDecl with a citeStructure, the text cannot be cited"}
    references = {
        tree: [ref.json() for ref in parser.find_refs(document.xml, structure=parser.structure)]
        for tree, parser in document.citeStructure.items()
    }
    if not references.get(document.default_tree):
        return {"error": "the citeStructure of the default tree matches nothing in the text"}
    language = document.xpath_processor.evaluate_single(
        "string((/TEI/text/body/div[1]/@xml:lang, /TEI/text/body/@xml:lang, /TEI/text/@xml:lang, /TEI/@xml:lang, "
        "/TEI/teiHeader/profileDesc/langUsage/language[1]/@ident, (/TEI/text//@xml:lang)[1])[1])"
    )
    return {
        "references": references,
        "paths": {tree: generate_paths(refs) for tree, refs in references.items()},
        "citeStructure": {tree: parser.structure.json() for tree, parser in document.citeStructure.items()},
        "default_tree": document.default_tree,
        "lang": language.string_value if language is not None else "",
    }


def prepare_text(job: dict) -> dict:
    started = time.time()
    result = {"identifier": job["identifier"], "status": "invalid", "messages": [], "warnings": [], "nav": None}
    try:
        with time_limit(job.get("timeout") or 0):
            adapt(job["source"], job["target"], job.get("xsl") or [], job.get("params"))
            errors, warnings = validator(job.get("rng"), job.get("sch")).check(job["target"])
            result["warnings"] = warnings
            if not errors:
                nav = navigation(job["target"])
                if "error" in nav:
                    errors = [f"citation: {nav['error']}"]
                else:
                    result["nav"] = nav
            result["messages"] = errors
            result["status"] = "invalid" if errors else "valid"
    except (Exception, TooLong) as error:
        result["status"] = "error"
        result["messages"] = [f"{type(error).__name__}: {str(error)[:300]}"]
    if result["status"] != "valid" and not job.get("keep"):
        shutil.rmtree(os.path.dirname(job["target"]), ignore_errors=True)
    result["seconds"] = round(time.time() - started, 2)
    return result
