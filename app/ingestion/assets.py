import hashlib
import json
import os
import shutil
import tempfile
import threading
from typing import Dict, List, Optional

from dapytains.app.database import Collection, db
from lxml import etree

from . import config, styles
from .manifest import combine, file_sha
from .models import Asset, Corpus, Text, now

FILES = {
    "html": "tei-to-html.xsl",
    "css": "reader.css",
    "legend": "conventions.html",
    "text": "tei-to-text.xsl",
    "elastic": "tei-to-elastic.xsl",
    "rng": "cllg-tei.rng",
    "sch": "cllg-tei.sch",
}
AFTER = {"html": "now", "text": "run", "elastic": "run", "rng": "run", "sch": "run", "css": "now", "legend": "now"}
PLAIN = ("css", "legend")
TYPES = {"css": "text/css", "legend": "text/html"}
MAX_SIZE = 8 * 1024 * 1024

_seen: Dict[str, object] = {"stamp": None, "data": {}}
_shas: Dict[tuple, str] = {}
_served: Dict[tuple, str] = {}
_lock = threading.Lock()


class AssetError(Exception):
    pass


def default(kind: str) -> str:
    if kind == "html":
        return config.html_xsl()
    if kind == "text":
        return config.TEXT_XSL
    if kind == "elastic":
        return config.ELASTIC_XSL
    if kind == "rng":
        return config.rng_path()
    if kind == "sch":
        return config.sch_path()
    if kind == "css":
        return config.READER_CSS
    if kind == "legend":
        return config.CONVENTIONS
    raise AssetError(f"unknown file: {kind}")


def pointer() -> str:
    return config.path("assets", "active.json")


def active() -> Dict[str, dict]:
    try:
        info = os.stat(pointer())
    except OSError:
        return {}
    stamp = (pointer(), info.st_mtime_ns, info.st_size)
    with _lock:
        if _seen["stamp"] != stamp:
            try:
                with open(pointer(), encoding="utf-8") as handle:
                    data = json.load(handle)
            except (OSError, ValueError):
                data = {}
            _seen["data"] = {kind: item for kind, item in data.items() if kind in FILES and os.path.isfile(item.get("path") or "")}
            _seen["stamp"] = stamp
        return dict(_seen["data"])


def sha_of(path: str) -> str:
    info = os.stat(path)
    key = (path, info.st_mtime_ns, info.st_size)
    if key not in _shas:
        _shas[key] = file_sha(path)
    return _shas[key]


def write_atomic(path: str, content: bytes) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    handle, temporary = tempfile.mkstemp(dir=os.path.dirname(path), suffix=".part")
    with os.fdopen(handle, "wb") as out:
        out.write(content)
    os.replace(temporary, path)


def paired(text: str, elastic: str) -> Dict[str, str]:
    folder = config.path("assets", "pairs", combine(sha_of(text), sha_of(elastic))[:16])
    out = {"text": os.path.join(folder, FILES["text"]), "elastic": os.path.join(folder, FILES["elastic"])}
    for kind, source in (("text", text), ("elastic", elastic)):
        if not os.path.isfile(out[kind]):
            with open(source, "rb") as handle:
                write_atomic(out[kind], handle.read())
    return out


def path(kind: str) -> str:
    found = active()
    if kind in ("text", "elastic") and ("text" in found or "elastic" in found):
        text = found["text"]["path"] if "text" in found else default("text")
        elastic = found["elastic"]["path"] if "elastic" in found else default("elastic")
        return paired(text, elastic)[kind]
    return found[kind]["path"] if kind in found else default(kind)


def tag(kind: str) -> str:
    item = active().get(kind)
    return (item.get("sha") or "")[:12] if item else ""


def version(kind: str) -> str:
    source = path(kind)
    return (active().get(kind, {}).get("sha") or sha_of(source))[:8] if os.path.isfile(source) else ""


def read_text(source: str) -> str:
    with open(source, encoding="utf-8-sig") as handle:
        return handle.read()


def compiled(kind: str, source: str) -> str:
    info = os.stat(source)
    key = (kind, source, info.st_mtime_ns, info.st_size)
    if key not in _served:
        try:
            text = read_text(source)
            _served[key] = styles.scope(text) if kind == "css" else styles.legend(text)
        except (UnicodeDecodeError, styles.StyleError) as error:
            raise AssetError(str(error))
    return _served[key]


def served(kind: str, ident=None) -> str:
    source = path(kind) if ident is None else default(kind) if ident == "default" else get(kind, ident).path
    return compiled(kind, source) if os.path.isfile(source) else ""


def public(kind: str) -> str:
    try:
        return served(kind)
    except AssetError:
        return served(kind, "default")


def save_pointer() -> None:
    data = {row.kind: {"id": row.id, "path": row.path, "sha": row.sha} for row in Asset.query.filter_by(active=True)}
    write_atomic(pointer(), json.dumps(data, indent=1, sort_keys=True).encode("utf-8"))


def first_error(error: Exception) -> str:
    text = " ".join(str(error).split())
    return text[:400] or type(error).__name__


def compile_xsl(processor, xsl: str) -> None:
    try:
        processor.new_xslt30_processor().compile_stylesheet(stylesheet_file=xsl)
    except Exception as error:
        raise AssetError(f"the stylesheet does not compile: {first_error(error)}")


def check(kind: str, target: str, processor) -> None:
    from .validation import Validator

    if kind == "html":
        compile_xsl(processor, target)
    elif kind == "text":
        compile_xsl(processor, target)
        compile_xsl(processor, paired(target, active().get("elastic", {}).get("path") or default("elastic"))["elastic"])
    elif kind == "elastic":
        compile_xsl(processor, paired(active().get("text", {}).get("path") or default("text"), target)["elastic"])
    elif kind == "rng":
        try:
            etree.RelaxNG(etree.parse(target))
        except (etree.RelaxNGParseError, etree.XMLSyntaxError) as error:
            raise AssetError(f"the schema cannot be read: {first_error(error)}")
    elif kind == "sch":
        try:
            Validator(processor, path("rng"), target)
        except Exception as error:
            raise AssetError(f"the rules do not compile: {first_error(error)}")
    elif kind in PLAIN:
        compiled(kind, target)


def store(kind: str, name: str, content: bytes, note: str, user: Optional[str], processor) -> Asset:
    if kind not in FILES:
        raise AssetError(f"unknown file: {kind}")
    if not content.strip():
        raise AssetError("the file is empty")
    if len(content) > MAX_SIZE:
        raise AssetError("the file is too big")
    if kind in PLAIN:
        try:
            content.decode("utf-8")
        except UnicodeDecodeError:
            raise AssetError("the file is not utf-8 text")
    else:
        try:
            etree.fromstring(content)
        except etree.XMLSyntaxError as error:
            raise AssetError(f"the file is not well formed xml: {first_error(error)}")
    sha = hashlib.sha256(content).hexdigest()
    same = Asset.query.filter_by(kind=kind, sha=sha).first()
    if same is not None:
        return same
    target = config.path("assets", kind, sha[:16], FILES[kind])
    write_atomic(target, content)
    try:
        check(kind, target, processor)
    except AssetError:
        shutil.rmtree(os.path.dirname(target), ignore_errors=True)
        raise
    row = Asset(kind=kind, name=(name or FILES[kind])[:200], sha=sha, size=len(content), path=target, note=(note or "").strip() or None, user=user)
    db.session.add(row)
    db.session.commit()
    return row


def get(kind: str, ident) -> Asset:
    row = Asset.query.filter_by(kind=kind, id=ident).first() if str(ident).isdigit() else None
    if row is None:
        raise AssetError("this version does not exist")
    return row


def use(kind: str, ident) -> Optional[Asset]:
    if kind not in FILES:
        raise AssetError(f"unknown file: {kind}")
    row = None if ident == "default" else get(kind, ident)
    for item in Asset.query.filter_by(kind=kind, active=True):
        item.active = False
    if row is not None:
        if not os.path.isfile(row.path):
            raise AssetError("the file of this version is missing")
        row.active, row.used = True, now()
    db.session.commit()
    save_pointer()
    return row


def remove(kind: str, ident) -> None:
    row = get(kind, ident)
    if row.active:
        raise AssetError("this version is in use, pick another one first")
    shutil.rmtree(os.path.dirname(row.path), ignore_errors=True)
    db.session.delete(row)
    db.session.commit()


def content(kind: str, ident) -> str:
    source = default(kind) if ident == "default" else get(kind, ident).path
    with open(source, encoding="utf-8") as handle:
        return handle.read()


def listing() -> List[dict]:
    rows: Dict[str, List[Asset]] = {}
    for row in Asset.query.order_by(Asset.created.desc(), Asset.id.desc()):
        rows.setdefault(row.kind, []).append(row)
    out = []
    for kind, name in FILES.items():
        source = default(kind)
        exists = os.path.isfile(source)
        out.append({
            "kind": kind, "file": name, "after": AFTER[kind], "active": next((row.id for row in rows.get(kind, []) if row.active), None),
            "default": {"name": os.path.basename(source), "version": sha_of(source)[:8] if exists else "", "size": os.path.getsize(source) if exists else 0},
            "versions": [row.json() for row in rows.get(kind, [])],
        })
    return out


def sample(identifier: str) -> Text:
    row = Text.query.filter(Text.identifier == identifier, Text.state.isnot(None)).first()
    if row is None or not row.stored or not os.path.isfile(row.stored):
        raise AssetError("this text is not ingested")
    return row


def first_chunk(row: Text) -> dict:
    chunk = (row.chunks or [None])[0]
    if not chunk:
        raise AssetError("this text has no chunk yet")
    return chunk


def render(xsl: str, identifier: str, processor) -> dict:
    from dapytains.tei.document import Document

    from .export import safe_passage

    row = sample(identifier)
    chunk = first_chunk(row)
    collection = Collection.query.filter_by(identifier=identifier).first()
    doc = Document(row.stored, processor=processor)
    tree = collection.default_tree if collection is not None else None
    passage = safe_passage(doc, chunk["start"], chunk["end"], tree)
    executable = processor.new_xslt30_processor().compile_stylesheet(stylesheet_file=xsl)
    node = processor.parse_xml(xml_text=etree.tostring(passage, encoding="unicode"))
    return {"text": identifier, "ref": chunk["start"], "end": chunk["end"], "lang": row.lang or "",
            "html": executable.transform_to_string(xdm_node=node) or ""}


def look(kind: str, ident, identifier: str, processor) -> dict:
    out = {"text": identifier, "css": served("css", ident if kind == "css" else None), "base": served("css"),
           "legend": served("legend", ident if kind == "legend" else None), "base_legend": served("legend"), "changes": []}
    if kind == "css":
        source = default(kind) if ident == "default" else get(kind, ident).path
        out["changes"] = styles.changes(read_text(path("css")), read_text(source))
    if identifier:
        out.update(render(path("html"), identifier, processor))
    return out


def attempt(kind: str, ident, identifier: str, processor) -> dict:
    from dapytains.tei.document import Document

    from .export import Stylesheets, chunk_documents
    from .validation import Validator

    if kind in PLAIN:
        return look(kind, ident, identifier, processor)
    xsl = default(kind) if ident == "default" else get(kind, ident).path
    if kind == "html":
        return {**render(xsl, identifier, processor), "css": served("css"), "legend": served("legend")}
    row = sample(identifier)
    if kind in ("rng", "sch"):
        rng = xsl if kind == "rng" else path("rng")
        sch = xsl if kind == "sch" else path("sch")
        errors, warnings = Validator(processor, rng, sch).check(row.stored)
        return {"text": identifier, "valid": not errors, "errors": errors, "warnings": warnings}
    found = active()
    text = xsl if kind == "text" else found.get("text", {}).get("path") or default("text")
    elastic = xsl if kind == "elastic" else found.get("elastic", {}).get("path") or default("elastic")
    pair = paired(text, elastic)
    sty = Stylesheets(None, pair["text"], pair["elastic"])
    doc = Document(row.stored, sty.proc)
    base = {"corpus": "try", "author": {}, "work": {}, "edition": {}, "text_title": identifier}
    item = next(iter(chunk_documents(doc, base, identifier, sty, lang=row.lang or "")), None)
    if item is None:
        raise AssetError("this text gives no chunk")
    document = item["document"]
    passages = [{"ref": entry.get("ref"), "text": entry.get("text")} for entry in (document.get("passages") or [])[:5]]
    return {"text": identifier, "ref": item["start"], "end": item["end"], "plain": document.get("text") or "", "passages": passages,
            "document": {key: value for key, value in document.items() if key not in ("passages", "text")}}


def corpora() -> List[str]:
    return [corpus.name for corpus in Corpus.query.order_by(Corpus.rank, Corpus.id)]
