import fnmatch
import os

WORDS = "ἐν ἀρχῇ ἦν ὁ λόγος καὶ ὁ λόγος ἦν πρὸς τὸν θεόν καὶ θεὸς ἦν ὁ λόγος".split()

HEADER = """<?xml version="1.0" encoding="UTF-8"?>
<TEI xmlns="http://www.tei-c.org/ns/1.0">
  <teiHeader>
    <fileDesc>
      <titleStmt><title>{title}</title><author>Somebody</author></titleStmt>
      <publicationStmt><p>Test file</p></publicationStmt>
      <sourceDesc><bibl><author>Somebody</author>, <title level="m">{title}</title>, <publisher>Press</publisher>, <date when="1950">1950</date>.</bibl></sourceDesc>
    </fileDesc>
    {encoding}
    <profileDesc><langUsage><language ident="grc">Greek</language></langUsage></profileDesc>
  </teiHeader>
  <text>
    <body>
      <div type="edition" n="{urn}" xml:lang="grc">
{books}
      </div>
    </body>
  </text>
</TEI>
"""

REFS = """<encodingDesc>
      <refsDecl n="default">
        <citeStructure match="/TEI/text/body/div[@type='edition']/div[@subtype='book']" use="@n" unit="book">
          <citeStructure match="div[@subtype='section']" use="@n" unit="section" delim="."/>
        </citeStructure>
      </refsDecl>
    </encodingDesc>"""


def tei(urn, title="A text", books=2, sections=3, words=12, refs=True, extra="", marker=""):
    parts = []
    for book in range(1, books + 1):
        inner = "".join(
            f'<div type="textpart" subtype="section" n="{section}"><p>{marker} {" ".join(WORDS[(book + section + i) % len(WORDS)] for i in range(words))}</p></div>'
            for section in range(1, sections + 1))
        parts.append(f'        <div type="textpart" subtype="book" n="{book}"><head>Book {book}</head>{inner}{extra}</div>')
    return HEADER.format(title=title, urn=urn, encoding=REFS if refs else "", books="\n".join(parts))


def resource(urn, path, title, parent=None):
    extra = f"<parent>{parent}</parent>" if parent else ""
    return f'<resource identifier="{urn}" filepath="{path}"><title>{title}</title><description>Edition of {title} (1950)</description>{extra}</resource>'


def write(path, content):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(content)


def make_corpus(folder, root="corpus-a", root_title="Corpus A", author_title="Author One", suffix="a-grc1",
                works=("w1", "w2"), work_titles=None, files=None, repeat_parent=False, creator=True):
    author = "urn:cts:greekLit:tlg0001"
    members = []
    for number, work in enumerate(works):
        urn = f"{author}.{work}.{suffix}"
        title = (work_titles or {}).get(work, f"Work {work}")
        name = f"{work}.xml"
        content = (files or {}).get(work)
        write(os.path.join(folder, "data", "tlg0001", name), content if content is not None else tei(urn, title, marker=work))
        made_by = '<dublinCore><creator xmlns="http://purl.org/dc/terms/">Author One</creator></dublinCore>' if creator else ""
        members.append(
            f'<collection identifier="{author}.{work}"><title>{title}</title>{made_by}<members>'
            f'{resource(urn, "./" + name, title + " edition", f"{author}.{work}" if repeat_parent else None)}'
            f'</members></collection>')
    write(os.path.join(folder, "data", "tlg0001", "metadata.xml"),
          f'<collection identifier="{author}"><title>{author_title}</title><members>{"".join(members)}</members></collection>')
    write(os.path.join(folder, "catalog.xml"),
          f'<collection identifier="{root}"><title>{root_title}</title><members>'
          f'<collection filepath="data/tlg0001/metadata.xml"/></members></collection>')
    return folder


class FakeIndices:
    def __init__(self, es):
        self.es = es

    def exists_alias(self, name):
        return name in self.es.aliases

    def get_alias(self, name):
        return {index: {} for index in sorted(self.es.aliases[name])}

    def exists(self, index):
        return index in self.es.docs or index in self.es.aliases

    def create(self, index, body=None):
        assert index not in self.es.docs
        self.es.docs[index] = {}
        self.es.meta[index] = (body or {}).get("mappings", {}).get("_meta")

    def get(self, index, allow_no_indices=True, ignore_unavailable=True):
        return {name: {} for name in self.es.docs if fnmatch.fnmatch(name, index)}

    def get_mapping(self, index):
        return {index: {"mappings": {"_meta": self.es.meta.get(index)}}}

    def delete(self, index, ignore_unavailable=False):
        self.es.docs.pop(index, None)
        for members in self.es.aliases.values():
            members.discard(index)

    def update_aliases(self, actions):
        for action in actions:
            (kind, spec), = action.items()
            if kind == "remove":
                self.es.aliases[spec["alias"]].discard(spec["index"])
            else:
                self.es.aliases.setdefault(spec["alias"], set()).add(spec["index"])

    def refresh(self, index):
        pass


class FakeCat:
    plugins_installed = ("analysis-icu",)

    def plugins(self, format="json"):
        return [{"component": name} for name in self.plugins_installed]


class FakeES:
    def __init__(self):
        self.docs, self.aliases, self.meta = {}, {}, {}
        self.indices, self.cat = FakeIndices(self), FakeCat()
        self.down = False

    def options(self, **kwargs):
        return self

    def check(self):
        if self.down:
            raise ConnectionError("elasticsearch is down")

    def delete_by_query(self, index, query, refresh=True, conflicts="proceed"):
        self.check()
        urn = query["term"]["text_urn"]
        doomed = [key for key, doc in self.docs[index].items() if doc.get("text_urn") == urn]
        for key in doomed:
            del self.docs[index][key]
        return {"deleted": len(doomed)}

    def live(self, alias):
        (index,) = self.aliases[alias]
        return self.docs[index]

    def bulk(self, client, actions, **kwargs):
        for action in actions:
            self.check()
            if action.get("_op_type") == "update":
                self.docs[action["_index"]][action["_id"]].update(action["doc"])
            else:
                self.docs[action["_index"]][action["_id"]] = action["_source"]
            yield True, {}
