import gzip
import json
import os
import re
import time
from collections import Counter
from typing import Dict, Iterator, List, Optional

from lxml import etree

from . import config
from .dates import from_description, parse_range, year_of

NS = {"t": "http://www.tei-c.org/ns/1.0"}
TEI = "{%s}" % NS["t"]
XML_MEDIA = "application/xml"

_tools: Dict[str, object] = {}


def clean(value: Optional[str]) -> str:
    return re.sub(r"\s+", " ", value or "").strip()


def squeeze(value: Optional[str]) -> str:
    return re.sub(r"(\s)\s+", r"\1", value or "")


def header_meta(root) -> dict:
    def text(el):
        return clean("".join(el.itertext())) if el is not None else ""

    sd = root.find(".//t:sourceDesc", NS)
    ed = {}
    if sd is not None:
        src = sd.find(".//t:bibl", NS)
        if src is None:
            src = sd.find(".//t:monogr", NS)
        if src is not None:
            ed["title"] = text(src.find("t:title", NS))
            ed["editors"] = list(dict.fromkeys(text(e) for e in src.iterfind(".//t:editor", NS) if text(e)))
            ed["publisher"] = text(src.find(".//t:publisher", NS))
            ed["place"] = text(src.find(".//t:pubPlace", NS))
            d = src.find(".//t:date[@when]", NS)
            if d is None:
                d = next((x for x in src.iterfind(".//t:date", NS) if not x.get("type")), None)
            ed["date"] = d.get("when") or text(d) if d is not None else ""
            year = year_of(ed["date"], d.get("when") if d is not None else None)
            if year is not None:
                ed["year"] = year
            ed["series"] = text(src.find(".//t:series/t:title", NS))
            ed["volume"] = text(src.find(".//t:biblScope[@unit='volume']", NS))
            ed["pages"] = text(src.find(".//t:biblScope[@unit='page']", NS))
            ed["sc"] = src.get("n", "")
    licence = root.find(".//t:publicationStmt//t:licence", NS)
    if licence is not None:
        ed["license"] = text(licence)
    return {k: v for k, v in ed.items() if v}


def dated(value: Optional[str]) -> dict:
    value = clean(value)
    found = parse_range(value) if value else None
    return {**({"date": value} if value else {}), **({"date_range": found} if found else {})}


def work_date(values: List[str], description: Optional[str]) -> dict:
    return dated(values[0] if values else from_description(description))


class Stylesheets:
    def __init__(self, html: Optional[str] = None, text: Optional[str] = None, elastic: Optional[str] = None):
        from saxonche import PySaxonProcessor
        self.proc = PySaxonProcessor(license=False)
        xp = self.proc.new_xslt30_processor()
        self.html = xp.compile_stylesheet(stylesheet_file=html) if html else None
        self.text = xp.compile_stylesheet(stylesheet_file=text or config.TEXT_XSL)
        self.elastic = xp.compile_stylesheet(stylesheet_file=elastic or config.ELASTIC_XSL)

    def node(self, element):
        return self.proc.parse_xml(xml_text=etree.tostring(element, encoding="unicode"))

    def run(self, exe, node, **params) -> str:
        exe.clear_parameters()
        for k, v in params.items():
            exe.set_parameter(k, self.proc.make_integer_value(v) if isinstance(v, int) else self.proc.make_string_value(v))
        return exe.transform_to_string(xdm_node=node) or ""


def reset() -> None:
    _tools.clear()


def stylesheets(html: Optional[str], text: Optional[str] = None, elastic: Optional[str] = None) -> Stylesheets:
    key = f"{html}|{text}|{elastic}"
    if key not in _tools:
        _tools[key] = Stylesheets(html, text, elastic)
    return _tools[key]


def safe_passage(doc, a, b, tree):
    try:
        return doc.get_passage(a, b if b != a else None, tree=tree)
    except Exception:
        if a == b:
            node = doc.citeStructure[tree].resolve_node(a)
            tei = etree.Element(TEI + "TEI", nsmap={None: NS["t"]})
            etree.SubElement(etree.SubElement(tei, TEI + "text"), TEI + "body").append(etree.fromstring(node.to_string()))
            return tei
        raise


def merge(a, b):
    for child in list(b.iterchildren()):
        kids = list(a.iterchildren())
        if kids and kids[-1].tag == child.tag and dict(kids[-1].attrib) == dict(child.attrib):
            merge(kids[-1], child)
        else:
            a.append(child)


def add_heads(doc, an, tree, part, lo):
    from dapytains.tei.document import get_xpath_proc

    xp = get_xpath_proc(doc.xml, processor=doc.xml_processor)
    cs = doc.citeStructure[tree]
    for a in an.leaves[lo].ancestors:
        unit = an.units[a]
        if unit.first != lo:
            continue
        node = cs.resolve_node(unit.ref)
        if node is None:
            continue
        xp.set_context(xdm_item=node)
        heads = list(xp.evaluate("./head") or [])
        attrs = dict(kv.split("=", 1) for kv in xp.evaluate_single(
            "string-join(for $a in @*[not(starts-with(name(), 'xml:'))] return name($a) || '=' || $a, '¦')").string_value.split("¦") if kv)
        name = node.name.rsplit("}", 1)[-1]
        for el in part.iter():
            if etree.QName(el).localname == name and all(el.get(k) == v for k, v in attrs.items()) and \
                    all(etree.QName(c).localname != "head" for c in el.iterchildren()):
                for h in reversed(list(heads)):
                    new = etree.fromstring(h.to_string())
                    if "{" not in el.tag:
                        for x in new.iter():
                            x.tag = etree.QName(x).localname
                        etree.cleanup_namespaces(new)
                    el.insert(0, new)
                break


def chunk_fragment(doc, an, tree, first, last):
    runs, lo = [], first
    for i in range(first + 1, last + 2):
        if i == last + 1 or an.leaves[i].ancestors != an.leaves[lo].ancestors:
            runs.append((lo, i - 1))
            lo = i
    frag = None
    for lo, hi in runs:
        a, b = an.leaves[lo].ref, an.leaves[hi].ref
        try:
            part = safe_passage(doc, a, b, tree)
        except Exception:
            part = None
            for i in range(lo, hi + 1):
                one = safe_passage(doc, an.leaves[i].ref, an.leaves[i].ref, tree)
                if part is None:
                    part = one
                else:
                    merge(part, one)
        add_heads(doc, an, tree, part, lo)
        if frag is None:
            frag = part
        else:
            merge(frag, part)
    return frag


def chunk_id(urn: str, chunk) -> str:
    return f"{urn}:{chunk.start}" if chunk.start == chunk.end else f"{urn}:{chunk.start}-{chunk.end}"


def chunk_documents(doc, base: dict, urn: str, sty: Stylesheets, overlap: int = 10, target: Optional[int] = None,
                    lang: str = "") -> Iterator[dict]:
    from .chunker import chunk_text

    tree = doc.default_tree
    chunks, an = chunk_text(doc, tree, **({"target": target} if target else {}))
    pos = {leaf.ref: i for i, leaf in enumerate(an.leaves)}
    refs = [leaf.ref for leaf in an.leaves]
    memo = {}

    def leaf_text(ref):
        if ref not in memo:
            memo[ref] = squeeze(sty.run(sty.text, sty.node(safe_passage(doc, ref, ref, tree)))).strip()
        return memo[ref]

    for k, c in enumerate(chunks):
        nested = []
        for i in range(pos[c.start], pos[c.end] + 1):
            leaf, ref = an.leaves[i], refs[i]
            txt = leaf_text(ref)
            before, after = refs[i - 1] if i else "", refs[i + 1] if i + 1 < len(refs) else ""
            window = " ".join(filter(None, [
                " ".join(leaf_text(before).split()[-overlap:]) if before else "", txt,
                " ".join(leaf_text(after).split()[:overlap]) if after else ""]))
            nested.append({
                "id": f"{urn}:{ref}", "ref": ref, "level": len(leaf.ancestors) + 1,
                "parent_refs": [an.units[a].ref for a in leaf.ancestors],
                **({"prev": f"{urn}:{before}"} if before else {}), **({"next": f"{urn}:{after}"} if after else {}),
                "words": len(txt.split()), "text": txt, "window": window})
        meta = {**base, "text_urn": urn, "chunk": {
            "start": c.start, "end": c.end, "index": k + 1, "of": len(chunks), "size": c.size, "size_unit": c.unit,
            "title": c.title, "cut_strength_after": c.cut_strength_after, "starts_mid_speech": c.starts_mid_speech,
            **({"speaker_at_start": c.speaker_at_start} if c.speaker_at_start else {}), "warnings": c.warnings}}
        passage = chunk_fragment(doc, an, tree, pos[c.start], pos[c.end])
        node = sty.node(passage)
        params = dict(
            meta=json.dumps(meta, ensure_ascii=False), id=chunk_id(urn, c), ref=c.start, urn=urn, tree=tree or "",
            unit="chunk", level=1, parents="[]",
            prev=chunk_id(urn, chunks[k - 1]) if k else "", next=chunk_id(urn, chunks[k + 1]) if k + 1 < len(chunks) else "",
            passages=json.dumps(nested, ensure_ascii=False))
        out = json.loads(sty.run(sty.elastic, node, **params))
        if isinstance(out.get("text"), str):
            out["text"] = squeeze(out["text"])
        if lang:
            out["lang"] = lang
        if out.get("lang"):
            out["lang"] = config.LANGS.get(out["lang"], out["lang"])
        yield {
            "document": out, "tree": tree, "start": c.start, "end": c.end,
            "xml": etree.tostring(passage, encoding="unicode"),
            "html": sty.run(sty.html, node) if sty.html else None,
        }


def read_documents(path: str) -> Iterator[dict]:
    with gzip.open(path, "rt", encoding="utf-8") as handle:
        for line in handle:
            if line.strip():
                yield json.loads(line)


def derive_text(job: dict) -> dict:
    from dapytains.tei.document import Document

    from ..prerendering import DiskPrerenderedCache
    from .prepare import TooLong, time_limit

    started = time.time()
    result = {"identifier": job["identifier"], "status": "error", "messages": []}
    partial = job["docs"] + ".part"
    try:
        with time_limit(job.get("timeout") or 0):
            sty = stylesheets(job.get("html") if job.get("render") else None, job.get("text"), job.get("elastic"))
            root = etree.parse(job["filepath"]).getroot()
            base = dict(job["base"])
            edition = {**header_meta(root), **(base.get("edition") or {})}
            base["edition"] = edition
            doc = Document(job["filepath"], sty.proc)
            os.makedirs(os.path.dirname(job["docs"]), exist_ok=True)
            chunks, langs, words, warnings = [], Counter(), 0, 0
            with gzip.open(partial, "wt", encoding="utf-8") as handle:
                for item in chunk_documents(doc, base, job["identifier"], sty, target=job.get("target"), lang=job.get("lang") or ""):
                    out = item["document"]
                    handle.write(json.dumps(out, ensure_ascii=False) + "\n")
                    if job.get("render"):
                        DiskPrerenderedCache.save_cache(job["identifier"], item["start"], item["end"], XML_MEDIA, item["tree"], item["xml"])
                        if item["html"] is not None:
                            DiskPrerenderedCache.save_cache(job["identifier"], item["start"], item["end"], "html", item["tree"], item["html"])
                    info = out["chunk"]
                    chunks.append({"start": info["start"], "end": info["end"], "title": info.get("title") or "",
                                   "size": info["size"], "unit": info["size_unit"]})
                    words += out.get("words") or 0
                    warnings += len(info.get("warnings") or [])
                    if out.get("lang"):
                        langs[out["lang"]] += 1
            if not chunks:
                raise ValueError("no chunk found, the default tree has no leaf with text")
            os.replace(partial, job["docs"])
            result.update(status="ok", chunks=chunks, words=words, warnings=warnings,
                          lang=langs.most_common(1)[0][0] if langs else (job.get("lang") or ""))
    except (Exception, TooLong) as error:
        result["messages"] = [f"chunks: {type(error).__name__}: {str(error)[:300]}"]
        result["slow"] = isinstance(error, TooLong)
        if os.path.exists(partial):
            os.remove(partial)
    result["seconds"] = round(time.time() - started, 2)
    return result
