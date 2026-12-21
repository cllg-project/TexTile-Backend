import csv
import io
import json
import re
from datetime import datetime, timezone
from typing import List, Optional

from lxml import etree

from .models import Sample, Shelf, User

TEI = "http://www.tei-c.org/ns/1.0"
XML_ID = "{http://www.w3.org/XML/1998/namespace}id"
XML_LANG = "{http://www.w3.org/XML/1998/namespace}lang"
HTML_TAGS = {"span", "a", "i", "b", "em", "strong", "q", "cite", "sup", "sub", "br", "p", "div", "section", "h2", "h3", "h4", "h5",
             "del", "ins", "s", "u", "mark", "small", "aside", "blockquote"}
HTML_ATTRIBUTES = {"class", "lang", "title", "dir"}
MAX_XML = 400000
FORMATS = {"json": "application/json", "xml": "application/xml", "csv": "text/csv", "tsv": "text/tab-separated-values", "txt": "text/plain",
           "annotations": "text/csv"}
FILES = {"annotations": "-annotations.csv"}


class SampleError(ValueError):
    pass


def words(text: str) -> List[str]:
    from ..ingestion.texts import TOKEN, norm

    return [norm(word) for word in TOKEN.findall(text or "") if not word.isdigit()]


def narrow(tokens: list, quote: str) -> Optional[list]:
    from ..ingestion.texts import norm

    wanted = words(quote)
    if not wanted:
        return None
    spots = [at for at, row in enumerate(tokens) if re.search(r"\w", row[0] or "") and not str(row[0]).isdigit()]
    names = [norm(tokens[at][0]) for at in spots]
    size = len(wanted)
    for at in range(len(names) - size + 1):
        if names[at:at + size] == wanted:
            return tokens[spots[at]:spots[at + size - 1] + 1]
    return None


def passage_xml(urn: str, ref: str, start: str, end: str) -> str:
    from dapytains.app.database import Collection, Navigation

    from ..prerendering import get_xml_passage_or_cache

    collection = Collection.query.filter_by(identifier=urn).first()
    if collection is None:
        return ""
    nav = Navigation.query.filter_by(collection_id=collection.id).first()
    tree = collection.default_tree
    paths = (nav.paths or {}).get(tree) if nav is not None else None
    if not paths or (ref and ref not in paths) or (start and (start not in paths or end not in paths)):
        return ""
    try:
        found = get_xml_passage_or_cache(collection, ref or start, end or None, tree)
    except Exception:
        return ""
    return found if len(found) <= MAX_XML else ""


def fill(urn: str, ref: str, start: str, end: str, quote: str) -> dict:
    from ..ingestion import config, indexer
    from ..ingestion.texts import SOURCE, describe, picked_refs, token_rows

    es = indexer.client()
    first = es.search(index=config.CHUNKS_INDEX, body={
        "query": {"bool": {"filter": [{"term": {"text_urn": urn}}]}}, "size": 1, "sort": [{"chunk.index": "asc"}],
        "_source": SOURCE})["hits"]["hits"]
    if not first:
        raise SampleError("this text is not in the index")
    info = describe(first[0]["_source"])
    refs = picked_refs(es, urn, ref, start, end) or []
    if (ref or start) and not refs:
        raise SampleError("this passage is not in the text")
    rows = [[str(value or "") for value in row] for row in token_rows(es, urn, refs, False)] if refs else []
    picked = narrow(rows, quote)
    meta = {
        "title": info["title"], "author": info["author"]["name"], "author_id": info["author"]["id"] or "", "work": info["work"]["title"],
        "work_urn": info["work"]["urn"] or "", "edition": info["edition"], "year": info["year"], "corpus": info["corpus_label"] or info["corpus"] or "",
        "lang": info["lang"], "date": info["work"]["date"] or info["author"]["date"] or "", "refs": [refs[0], refs[-1]] if refs else [],
        "tokens_of": "quote" if picked is not None else "passage",
    }
    return {"xml": passage_xml(urn, ref, start, end), "tokens": picked if picked is not None else rows, "meta": meta}


def stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def lemmas_of(sample: Sample) -> str:
    return " ".join(row[1] or row[0] for row in sample.tokens or [] if re.search(r"\w", row[0] or ""))


def pos_of(sample: Sample) -> str:
    return " ".join(row[2] or "_" for row in sample.tokens or [] if re.search(r"\w", row[0] or ""))


def w3c(row: Sample, item) -> dict:
    body = [{"type": "TextualBody", "purpose": "tagging", "value": tag} for tag in item.tags or []]
    if item.body:
        body.append({"type": "TextualBody", "purpose": "commenting", "value": item.body, "format": "text/plain"})
    quote = row.quote or ""
    return {"@context": "http://www.w3.org/ns/anno.jsonld", "id": f"sample-{row.id}-{item.uid}", "type": "Annotation",
            "created": item.created.isoformat() if item.created else None, "modified": item.updated.isoformat() if item.updated else None, "body": body,
            "target": {"source": f"{row.text}#{row.ref}" if row.ref else row.text, "selector": [
                {"type": "TextQuoteSelector", "exact": item.quote, "prefix": quote[max(0, item.start - 32):item.start], "suffix": quote[item.end:item.end + 32]},
                {"type": "TextPositionSelector", "start": item.start, "end": item.end}]}}


def as_json(shelf: Shelf, rows: List[Sample], user: User, important: List[str]) -> str:
    return json.dumps({"corpus": {**shelf.json(len(rows)), "by": user.name, "exported": stamp()}, "important": important,
                       "samples": [{**row.json(), "lemmas": lemmas_of(row), "pos": pos_of(row), "annotations": [w3c(row, item) for item in row.annotations]}
                                   for row in rows]},
                      ensure_ascii=False, indent=2)


def note_line(item) -> str:
    tags = f" [{', '.join(item.tags)}]" if item.tags else ""
    return f"{item.quote}{tags}{' ' + item.body if item.body else ''}"


def as_csv(rows: List[Sample], sep: str = ",") -> str:
    out = io.StringIO()
    writer = csv.writer(out, delimiter=sep, lineterminator="\n")
    writer.writerow(["sample", "text", "ref", "title", "author", "work", "edition", "corpus", "lang", "quote", "lemmas", "pos", "comments", "annotations",
                     "created"])
    for row in rows:
        meta = row.meta or {}
        writer.writerow([row.id, row.text, row.ref or "", meta.get("title", ""), meta.get("author", ""), meta.get("work", ""), meta.get("edition", ""),
                         meta.get("corpus", ""), meta.get("lang", ""), row.quote, lemmas_of(row), pos_of(row), "\n\n".join(item.body for item in row.comments),
                         "\n".join(note_line(item) for item in row.annotations), (row.created.isoformat() if row.created else "")])
    return out.getvalue()


def as_annotations(rows: List[Sample]) -> str:
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(["sample", "text", "ref", "title", "author", "lang", "annotated", "tags", "comment", "start", "end", "before", "after", "created"])
    for row in rows:
        meta, quote = row.meta or {}, row.quote or ""
        for item in row.annotations:
            writer.writerow([row.id, row.text, row.ref or "", meta.get("title", ""), meta.get("author", ""), meta.get("lang", ""), item.quote,
                             "; ".join(item.tags or []), item.body or "", item.start, item.end, " ".join(quote[max(0, item.start - 60):item.start].split()),
                             " ".join(quote[item.end:item.end + 60].split()), (item.created.isoformat() if item.created else "")])
    return out.getvalue()


def as_tsv(rows: List[Sample]) -> str:
    out = ["sample\ttext\tref\tform\tlemma\tpos"]
    for row in rows:
        for token in row.tokens or []:
            out.append("\t".join([str(row.id), row.text, " ".join(str(token[3] if len(token) > 3 else row.ref or "").split())]
                                 + [" ".join(str(value or "").split()) for value in token[:3]]))
        out.append("")
    return "\n".join(out) + "\n"


def as_text(shelf: Shelf, rows: List[Sample]) -> str:
    out = [shelf.name, "=" * len(shelf.name), ""]
    if shelf.note:
        out += [shelf.note, ""]
    for row in rows:
        meta = row.meta or {}
        head = ", ".join(part for part in [meta.get("author"), meta.get("title")] if part)
        out.append(f"{head} {row.ref or ''}".strip())
        out.append(row.quote)
        for item in row.comments:
            out.append("# " + item.body)
        for item in row.annotations:
            out.append("@ " + note_line(item))
        out.append("")
    return "\n".join(out)


def tei(tag: str, parent=None, text: Optional[str] = None, **attrs):
    element = etree.Element(f"{{{TEI}}}{tag}", nsmap={None: TEI}) if parent is None else etree.SubElement(parent, f"{{{TEI}}}{tag}")
    for key, value in attrs.items():
        if value not in (None, ""):
            element.set({"xml_id": XML_ID, "xml_lang": XML_LANG}.get(key, key.replace("_", "-")), str(value))
    if text:
        element.text = text
    return element


def passage_body(xml: str, prefix: str):
    try:
        root = etree.fromstring(xml.encode("utf-8"))
    except (etree.XMLSyntaxError, ValueError):
        return []
    names = {element.get(XML_ID): f"{prefix}-{element.get(XML_ID)}" for element in root.iter() if element.get(XML_ID)}
    for element in root.iter():
        for key, value in element.attrib.items():
            if key == XML_ID:
                element.set(key, names[value])
            elif "#" in value:
                element.set(key, " ".join("#" + names.get(part[1:], part[1:]) if part.startswith("#") else part for part in value.split()))
    found = root.findall(f".//{{{TEI}}}body") or [root]
    return list(found[0])


def as_xml(shelf: Shelf, rows: List[Sample], user: User) -> str:
    root = tei("teiCorpus")
    head = tei("teiHeader", root)
    desc = tei("fileDesc", head)
    title = tei("titleStmt", desc)
    tei("title", title, shelf.name)
    resp = tei("respStmt", title)
    tei("resp", resp, "compiled by")
    tei("name", resp, user.name or user.email)
    tei("p", tei("publicationStmt", desc), f"Exported from Biblissima Textes on {stamp()}")
    tei("p", tei("sourceDesc", desc), shelf.note or "Samples of texts of Biblissima Textes")
    for row in rows:
        meta = row.meta or {}
        doc = tei("TEI", root, xml_id=f"sample-{row.id}")
        file_desc = tei("fileDesc", tei("teiHeader", doc))
        statement = tei("titleStmt", file_desc)
        tei("title", statement, meta.get("title") or row.text)
        if meta.get("author"):
            tei("author", statement, meta["author"])
        tei("p", tei("publicationStmt", file_desc), "Sample")
        bibl = tei("bibl", tei("sourceDesc", file_desc))
        tei("idno", bibl, row.text, type="urn")
        if row.ref:
            tei("citedRange", bibl, row.ref)
        for key in ("edition", "corpus"):
            if meta.get(key):
                tei("note", bibl, meta[key], type=key)
        div = tei("div", tei("body", tei("text", doc, xml_lang=meta.get("lang") or None)), type="sample", n=row.ref or None)
        tei("quote", div, row.quote)
        if row.tokens:
            tagged = tei("ab", div, type="tokens")
            for token in row.tokens:
                tei("w" if re.search(r"\w", token[0] or "") else "pc", tagged, token[0], lemma=token[1] or None, pos=token[2] or None)
        for item in row.comments:
            tei("note", div, item.body, type="comment")
        for item in row.annotations:
            note = tei("note", div, type="annotation", n=f"{item.start}-{item.end}")
            tei("quote", note, item.quote)
            for tag in item.tags or []:
                tei("term", note, tag)
            if item.body:
                tei("p", note, item.body)
        if row.xml:
            passage = tei("div", div, type="passage")
            for child in passage_body(row.xml, f"s{row.id}"):
                passage.append(child)
    return etree.tostring(root, encoding="unicode", pretty_print=True)


def export(shelf: Shelf, rows: List[Sample], user: User, important: List[str], kind: str) -> str:
    if kind == "xml":
        return '<?xml version="1.0" encoding="UTF-8"?>\n' + as_xml(shelf, rows, user)
    if kind == "csv":
        return "﻿" + as_csv(rows)
    if kind == "tsv":
        return as_tsv(rows)
    if kind == "txt":
        return as_text(shelf, rows)
    if kind == "annotations":
        return "\ufeff" + as_annotations(rows)
    return as_json(shelf, rows, user, important)
