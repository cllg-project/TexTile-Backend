import os
import subprocess

import pytest

from ingestion_samples import FakeES, make_corpus, tei, write

AUTHOR = "urn:cts:greekLit:tlg0001"
ALIAS = "chunks"


@pytest.fixture
def ingest(tmp_path, monkeypatch):
    from app import app
    from app.ingestion import config, indexer
    from app.prerendering import DiskPrerenderedCache
    from dapytains.app.database import db

    monkeypatch.setenv("INGEST_DIR", str(tmp_path / "ingest"))
    monkeypatch.setattr(DiskPrerenderedCache, "ROOT", tmp_path / "cache")
    monkeypatch.setattr(config, "CHUNKS_INDEX", ALIAS)
    es = FakeES()
    monkeypatch.setattr(indexer, "client", lambda: es)
    monkeypatch.setattr(indexer.helpers, "streaming_bulk", es.bulk)
    with app.app_context():
        db.drop_all()
        db.create_all()
        yield type("Ingest", (), {"app": app, "es": es, "tmp": tmp_path, "db": db})
        db.session.remove()
        db.drop_all()


def add(ingest, name, folder, **options):
    from app.ingestion import pipeline
    return pipeline.save_corpus(name, str(folder), "catalog.xml", **options)


def run(name, **options):
    from app.ingestion import pipeline
    return pipeline.run(name, workers=0, **options)


def collection(identifier):
    from dapytains.app.database import Collection
    return Collection.query.filter_by(identifier=identifier).first()


def text_row(identifier, corpus=None):
    from app.ingestion.models import Corpus, Text
    query = Text.query.filter_by(identifier=identifier)
    if corpus:
        query = query.filter_by(corpus_id=Corpus.query.filter_by(name=corpus).one().id)
    return query.first()


def docs_of(ingest, urn):
    return [doc for doc in ingest.es.live(ALIAS).values() if doc["text_urn"] == urn]


def cache_folder(identifier):
    from app.prerendering import DiskPrerenderedCache
    return DiskPrerenderedCache.ROOT / DiskPrerenderedCache.sha_subfolders(identifier)


# ---- one corpus ---------------------------------------------------------------

def test_a_corpus_ends_up_readable_and_searchable(ingest):
    add(ingest, "a", make_corpus(ingest.tmp / "a"))
    report = run("a")
    assert report["errors"] == []
    assert report["texts"]["added"] == 2 and report["texts"]["invalid"] == 0

    urn = f"{AUTHOR}.w1.a-grc1"
    client = ingest.app.test_client()
    root = client.get("/collection/").get_json()
    assert root["@id"] == "root" and [m["@id"] for m in root["member"]] == ["corpus-a"]
    author = client.get(f"/collection/?id={AUTHOR}").get_json()
    assert author["title"] == "Author One" and author["totalChildren"] == 2
    nav = client.get(f"/navigation/?resource={urn}&down=1").get_json()
    assert [m["identifier"] for m in nav["member"]] == ["1", "2"]

    chunks = client.get(f"/chunks/?resource={urn}").get_json()
    assert chunks["total"] == 1 and chunks["chunks"][0]["start"] == "1.1" and chunks["chunks"][0]["end"] == "2.3"
    page = client.get(f"/document/?resource={urn}&start=1.1&end=2.3&mediaType=html")
    assert page.status_code == 200 and "Book 1" in page.get_data(as_text=True)

    (doc,) = docs_of(ingest, urn)
    assert doc["author"] == {"id": AUTHOR, "name": "Author One"}
    assert doc["work"]["urn"] == f"{AUTHOR}.w1" and doc["work"]["title"] == "Work w1"
    assert doc["corpus"] == "a" and doc["lang"] == "grc" and doc["edition"]["year"] == 1950
    assert [leaf["ref"] for leaf in doc["passages"]] == ["1.1", "1.2", "1.3", "2.1", "2.2", "2.3"]
    assert "λόγος" in doc["text"]


def test_a_second_run_does_nothing(ingest):
    add(ingest, "a", make_corpus(ingest.tmp / "a"))
    run("a")
    before = dict(ingest.es.live(ALIAS))
    report = run("a")
    assert report["texts"] == {"unchanged": 2, "total": 2, "invalid": 0, "failed": 0, "removed": 0}
    assert report["chunks"].get("texts", 0) == 0 and report["index"].get("documents", 0) == 0
    assert ingest.es.live(ALIAS) == before


def test_a_changed_text_replaces_its_pages_and_documents(ingest):
    folder = make_corpus(ingest.tmp / "a")
    add(ingest, "a", folder)
    run("a")
    urn = f"{AUTHOR}.w1.a-grc1"
    old_file = text_row(urn).stored
    stale = cache_folder(urn) / "stale.prerender"
    stale.write_text("{}")

    write(folder / "data/tlg0001/w1.xml", tei(urn, "Work w1", books=3, marker="νέον"))
    report = run("a")
    assert report["texts"]["modified"] == 1 and report["texts"]["unchanged"] == 1
    assert not stale.exists() and any(cache_folder(urn).iterdir())
    assert not os.path.exists(old_file) and os.path.isfile(text_row(urn).stored)
    (doc,) = docs_of(ingest, urn)
    assert "νέον" in doc["text"] and doc["passages"][-1]["ref"] == "3.3"
    nav = ingest.app.test_client().get(f"/navigation/?resource={urn}&down=1").get_json()
    assert [m["identifier"] for m in nav["member"]] == ["1", "2", "3"]


def test_a_text_removed_from_the_catalog_leaves_nothing_behind(ingest):
    folder = make_corpus(ingest.tmp / "a")
    add(ingest, "a", folder)
    run("a")
    gone = f"{AUTHOR}.w2.a-grc1"
    stored = text_row(gone).stored
    make_corpus(folder, works=("w1",))
    report = run("a")
    assert report["texts"]["removed"] == 1
    assert collection(gone) is None and collection(f"{AUTHOR}.w2") is None
    assert collection(AUTHOR).nb_children == 1
    assert docs_of(ingest, gone) == [] and not cache_folder(gone).exists()
    assert text_row(gone) is None and not os.path.exists(stored)


def test_an_invalid_text_is_refused_and_reported(ingest):
    urn = f"{AUTHOR}.w2.a-grc1"
    bad = tei(urn, extra="<nonsense>x</nonsense>")
    add(ingest, "a", make_corpus(ingest.tmp / "a", files={"w2": bad}))
    report = run("a")
    assert report["texts"]["invalid"] == 1
    assert report["problems"][0]["path"] == "data/tlg0001/w2.xml" and "schema" in report["problems"][0]["messages"][0]
    assert collection(urn) is None and collection(f"{AUTHOR}.w2") is None
    assert text_row(urn).status == "invalid" and docs_of(ingest, urn) == []
    assert run("a")["texts"]["unchanged"] == 2


def test_a_text_that_cannot_be_cited_is_refused(ingest, monkeypatch):
    monkeypatch.setenv("INGEST_AUTO_CITE_WORDS", "0")
    urn = f"{AUTHOR}.w2.a-grc1"
    add(ingest, "a", make_corpus(ingest.tmp / "a", files={"w2": tei(urn, refs=False)}))
    report = run("a")
    assert report["texts"]["invalid"] == 1 and "citation" in text_row(urn).messages[0]
    assert collection(urn) is None


def test_a_text_that_becomes_invalid_keeps_its_last_good_version(ingest):
    folder = make_corpus(ingest.tmp / "a")
    add(ingest, "a", folder)
    run("a")
    urn = f"{AUTHOR}.w1.a-grc1"
    before = docs_of(ingest, urn)
    write(folder / "data/tlg0001/w1.xml", tei(urn, extra="<nonsense>x</nonsense>"))
    report = run("a")
    assert report["texts"]["invalid"] == 1
    row = text_row(urn)
    assert row.status == "invalid" and row.state is not None and os.path.isfile(row.stored)
    assert collection(urn) is not None and docs_of(ingest, urn) == before

    write(folder / "data/tlg0001/w1.xml", tei(urn, marker="διόρθωσις"))
    run("a")
    assert text_row(urn).status == "valid" and "διόρθωσις" in docs_of(ingest, urn)[0]["text"]


def test_only_keeps_the_texts_that_match(ingest):
    add(ingest, "a", make_corpus(ingest.tmp / "a"), only="data/tlg0001/w1*")
    report = run("a")
    assert report["texts"]["total"] == 1
    assert collection(f"{AUTHOR}.w1.a-grc1") is not None and collection(f"{AUTHOR}.w2") is None


def test_a_link_written_twice_is_stored_once(ingest):
    add(ingest, "a", make_corpus(ingest.tmp / "a", repeat_parent=True))
    assert run("a")["errors"] == []
    assert collection(f"{AUTHOR}.w1").nb_children == 1


def test_an_id_defined_twice_keeps_its_first_title(ingest):
    folder = make_corpus(ingest.tmp / "a")
    write(folder / "data/dubia/metadata.xml",
          f'<collection identifier="{AUTHOR}"><title>Pseudo Author</title><members>'
          f'<collection identifier="{AUTHOR}.w9"><title>Work w9</title><members>'
          f'<resource identifier="{AUTHOR}.w9.a-grc1" filepath="./w9.xml"><title>Work w9</title></resource>'
          f'</members></collection></members></collection>')
    write(folder / "data/dubia/w9.xml", tei(f"{AUTHOR}.w9.a-grc1"))
    write(folder / "catalog.xml",
          '<collection identifier="corpus-a"><title>Corpus A</title><members>'
          '<collection filepath="data/tlg0001/metadata.xml"/><collection filepath="data/dubia/metadata.xml"/>'
          '</members></collection>')
    add(ingest, "a", folder)
    report = run("a")
    assert report["catalog"]["duplicates"] == [{"identifier": AUTHOR, "kept": "Author One", "ignored": "Pseudo Author"}]
    assert collection(AUTHOR).title == "Author One" and collection(AUTHOR).nb_children == 3


def test_a_file_missing_from_the_catalog_is_reported(ingest):
    folder = make_corpus(ingest.tmp / "a")
    write(folder / "data/tlg0001/forgotten.xml", tei("urn:x"))
    add(ingest, "a", folder)
    assert run("a")["unlisted"] == ["data/tlg0001/forgotten.xml"]


def test_a_failed_merge_changes_nothing(ingest, monkeypatch):
    from app.ingestion import catalog, config
    from dapytains.app.database import Collection

    folder = make_corpus(ingest.tmp / "a", works=("w1",))
    add(ingest, "a", folder)
    run("a")
    make_corpus(folder)
    with monkeypatch.context() as patch:
        patch.setattr(catalog, "count_children", lambda: 1 / 0)
        with pytest.raises(ZeroDivisionError):
            run("a")
    assert collection(f"{AUTHOR}.w2") is None and Collection.query.count() == 5
    stored = [name for _, _, names in os.walk(config.path("tei")) for name in names]
    assert stored == ["w1.xml"]


# ---- several corpora ----------------------------------------------------------

def two_corpora(ingest, first=("a", 10), second=("b", 20)):
    add(ingest, "a", make_corpus(ingest.tmp / "a"), rank=dict([first, second])["a"])
    add(ingest, "b", make_corpus(ingest.tmp / "b", root="corpus-b", root_title="Corpus B", author_title="Auctor Primus",
                                 suffix="b-grc1", works=("w2", "w3"), work_titles={"w2": "Opus w2"}), rank=dict([first, second])["b"])


def test_two_corpora_share_their_author_and_work_nodes(ingest):
    two_corpora(ingest)
    run("a")
    report = run("b")
    assert report["errors"] == [] and report["catalog"]["shared"] == 2
    author = collection(AUTHOR)
    assert author.title == "Author One" and author.nb_children == 3
    assert sorted(parent.identifier for parent in author.parents) == ["corpus-a", "corpus-b"]
    work = collection(f"{AUTHOR}.w2")
    assert work.title == "Work w2"
    assert sorted(child.identifier for child in work.children) == [f"{AUTHOR}.w2.a-grc1", f"{AUTHOR}.w2.b-grc1"]
    names = {doc["author"]["name"] for doc in ingest.es.live(ALIAS).values()}
    assert names == {"Author One"}


def test_the_better_ranked_corpus_gives_the_titles_even_when_it_comes_later(ingest):
    two_corpora(ingest, first=("a", 20), second=("b", 10))
    run("a")
    assert collection(AUTHOR).title == "Author One"
    report = run("b")
    assert report["catalog"]["retitled"] == 2 and report["chunks"]["renamed"] == 2
    assert collection(AUTHOR).title == "Auctor Primus" and collection(f"{AUTHOR}.w2").title == "Opus w2"
    docs = ingest.es.live(ALIAS).values()
    assert {doc["author"]["name"] for doc in docs} == {"Auctor Primus"}
    assert {doc["work"]["title"] for doc in docs if doc["work"]["urn"].endswith("w2")} == {"Opus w2"}


def test_a_title_picked_by_hand_wins_and_can_be_dropped(ingest):
    from app.ingestion import catalog, pipeline

    two_corpora(ingest)
    run("a")
    run("b")
    listed = {item["identifier"]: item for item in catalog.shared_titles()}
    assert listed[AUTHOR]["titles"] == {"a": "Author One", "b": "Auctor Primus"}
    catalog.pick_title(AUTHOR, "The Author")
    ingest.db.session.commit()
    pipeline.index(workers=0)
    assert collection(AUTHOR).title == "The Author"
    assert {doc["author"]["name"] for doc in ingest.es.live(ALIAS).values()} == {"The Author"}
    run("b", force=True)
    assert collection(AUTHOR).title == "The Author"
    catalog.pick_title(AUTHOR, None)
    assert collection(AUTHOR).title == "Author One"


def test_an_edition_id_belongs_to_one_corpus(ingest):
    add(ingest, "a", make_corpus(ingest.tmp / "a"))
    add(ingest, "b", make_corpus(ingest.tmp / "b", root="corpus-b", suffix="a-grc1", works=("w2", "w3")))
    run("a")
    kept = docs_of(ingest, f"{AUTHOR}.w2.a-grc1")
    report = run("b")
    assert report["texts"]["conflict"] == 1
    row = text_row(f"{AUTHOR}.w2.a-grc1", "b")
    assert row.status == "conflict" and "corpus a" in row.messages[0]
    assert docs_of(ingest, f"{AUTHOR}.w2.a-grc1") == kept
    assert collection(f"{AUTHOR}.w3.a-grc1") is not None

    make_corpus(ingest.tmp / "b", root="corpus-b", suffix="a-grc1", works=("w3",))
    run("b")
    assert docs_of(ingest, f"{AUTHOR}.w2.a-grc1") == kept


def test_removing_a_corpus_keeps_what_another_one_still_needs(ingest):
    from app.ingestion import pipeline
    from app.ingestion.models import Corpus

    two_corpora(ingest)
    run("a")
    run("b")
    report = pipeline.remove("b")
    assert report["catalog"]["released"] == 2
    assert Corpus.query.filter_by(name="b").first() is None
    assert collection("corpus-b") is None and collection(f"{AUTHOR}.w3") is None
    assert collection(AUTHOR).nb_children == 2 and collection(f"{AUTHOR}.w2").nb_children == 1
    assert {doc["corpus"] for doc in ingest.es.live(ALIAS).values()} == {"a"}
    assert not os.path.exists(ingest.tmp / "ingest" / "tei" / "b")


def test_the_same_root_id_in_two_corpora_is_refused(ingest):
    from app.ingestion import catalog

    add(ingest, "a", make_corpus(ingest.tmp / "a"))
    add(ingest, "b", make_corpus(ingest.tmp / "b", suffix="b-grc1", works=("w3",)))
    run("a")
    with pytest.raises(catalog.CatalogError, match="already used by corpus a"):
        run("b")
    assert collection(f"{AUTHOR}.w3") is None


# ---- adaptation ---------------------------------------------------------------

DROP = """<xsl:stylesheet version="3.0" xmlns:xsl="http://www.w3.org/1999/XSL/Transform"
    xmlns:tei="http://www.tei-c.org/ns/1.0">
  <xsl:param name="keep" select="'no'"/>
  <xsl:mode on-no-match="shallow-copy"/>
  <xsl:template match="tei:nonsense[$keep = 'no']"/>
</xsl:stylesheet>"""


def test_an_adaptation_stylesheet_makes_a_foreign_file_valid(ingest):
    urn = f"{AUTHOR}.w1.a-grc1"
    folder = make_corpus(ingest.tmp / "a", works=("w1",), files={"w1": tei(urn, extra="<nonsense>x</nonsense>")})
    write(folder / "xsl/drop.xsl", DROP)
    add(ingest, "a", folder)
    assert run("a")["texts"]["invalid"] == 1

    add(ingest, "a", folder, xsl=["xsl/drop.xsl"])
    report = run("a")
    assert report["texts"]["invalid"] == 0 and report["texts"]["added"] == 1
    stored = open(text_row(urn).stored, encoding="utf-8").read()
    assert "nonsense" not in stored and "nonsense" in open(folder / "data/tlg0001/w1.xml").read()

    add(ingest, "a", folder, xsl=["xsl/drop.xsl"], params={"keep": "yes"})
    report = run("a")
    assert report["texts"]["invalid"] == 1 and text_row(urn).state is not None


# ---- check --------------------------------------------------------------------

def check(name, **options):
    from app.ingestion import pipeline
    return pipeline.check(name, **options)


def test_a_check_says_what_a_run_would_do_and_changes_nothing(ingest):
    from app.ingestion.models import Text

    urn = f"{AUTHOR}.w1.a-grc1"
    folder = make_corpus(ingest.tmp / "a")
    add(ingest, "a", folder)
    report = check("a")
    assert report["texts"] == {"added": 2, "total": 2, "removed": 0} and report["current"] is False
    assert [item["change"] for item in report["changes"]] == ["added", "added"]
    assert Text.query.count() == 0 and collection(AUTHOR) is None and ingest.es.aliases == {}

    run("a")
    report = check("a")
    assert report["current"] is True and report["changes"] == [] and report["texts"]["unchanged"] == 2

    make_corpus(folder, works=("w1",), files={"w1": tei(urn, "Work w1", marker="νέον")})
    sha = text_row(urn).sha
    report = check("a")
    assert report["texts"] == {"modified": 1, "total": 1, "removed": 1} and report["current"] is False
    assert [(item["path"], item["change"]) for item in report["changes"]] == [
        ("data/tlg0001/w1.xml", "modified"), ("data/tlg0001/w2.xml", "removed")]
    assert text_row(urn).sha == sha and text_row(f"{AUTHOR}.w2.a-grc1").status == "valid"
    assert "νέον" not in docs_of(ingest, urn)[0]["text"] and len(ingest.es.live(ALIAS)) == 2


def test_a_check_sees_pages_and_documents_that_are_behind(ingest, monkeypatch):
    from app.ingestion import config

    add(ingest, "a", make_corpus(ingest.tmp / "a"))
    ingest.es.down = True
    run("a")
    report = check("a")
    assert report["unindexed"] == 2 and report["outdated"] == 0 and report["current"] is False
    ingest.es.down = False
    run("a")
    assert check("a")["current"] is True
    monkeypatch.setattr(config, "OUTPUT_VERSION", str(int(config.OUTPUT_VERSION) + 1))
    report = check("a")
    assert report["outdated"] == 2 and report["unindexed"] == 0 and report["texts"]["unchanged"] == 2
    assert report["current"] is False


# ---- chunks that fail ---------------------------------------------------------

def test_a_text_stopped_for_being_too_slow_waits_until_something_changes(ingest, monkeypatch):
    from app.ingestion import pipeline

    urn = f"{AUTHOR}.w1.a-grc1"
    add(ingest, "a", make_corpus(ingest.tmp / "a"))
    real, calls = pipeline.derive_text, []

    def slow(job):
        calls.append(job["identifier"])
        if job["identifier"] != urn:
            return real(job)
        return {"identifier": urn, "status": "error", "messages": ["chunks: TooLong: stopped after 900 s"], "slow": True}

    monkeypatch.setattr(pipeline, "derive_text", slow)
    report = run("a")
    assert [item["identifier"] for item in report["chunks"]["failed"]] == [urn]
    assert text_row(urn).state is not None and len(ingest.es.live(ALIAS)) == 1
    assert run("a")["chunks"]["skipped"] == 1 and calls.count(urn) == 1
    assert check("a")["current"] is True

    monkeypatch.setenv("INGEST_TEXT_TIMEOUT", "0")
    assert check("a")["outdated"] == 1
    run("a")
    assert calls.count(urn) == 2
    run("a", force=True)
    assert calls.count(urn) == 3


def test_a_failure_that_is_not_a_timeout_is_tried_again(ingest, monkeypatch):
    from app.ingestion import pipeline

    urn = f"{AUTHOR}.w1.a-grc1"
    add(ingest, "a", make_corpus(ingest.tmp / "a"))
    real = pipeline.derive_text
    broken = lambda job: real(job) if job["identifier"] != urn else {  # noqa: E731
        "identifier": urn, "status": "error", "messages": ["chunks: OSError: disk full"], "slow": False}
    monkeypatch.setattr(pipeline, "derive_text", broken)
    assert len(run("a")["chunks"]["failed"]) == 1 and check("a")["outdated"] == 1
    monkeypatch.setattr(pipeline, "derive_text", real)
    report = run("a")
    assert report["chunks"]["texts"] == 1 and report["texts"]["unchanged"] == 2 and len(docs_of(ingest, urn)) == 1


def test_a_changed_text_that_cannot_be_cut_leaves_no_old_document(ingest, monkeypatch):
    from app.ingestion import pipeline

    urn = f"{AUTHOR}.w1.a-grc1"
    folder = make_corpus(ingest.tmp / "a")
    add(ingest, "a", folder)
    run("a")
    assert len(docs_of(ingest, urn)) == 1
    write(folder / "data/tlg0001/w1.xml", tei(urn, "Work w1", marker="νέον"))
    monkeypatch.setattr(pipeline, "derive_text", lambda job: {
        "identifier": job["identifier"], "status": "error", "messages": ["chunks: ValueError: boom"]})
    report = run("a")
    assert report["index"]["deleted"] == 1 and docs_of(ingest, urn) == [] and len(ingest.es.live(ALIAS)) == 1
    assert ingest.app.test_client().get(f"/chunks/?resource={urn}").status_code == 404
    assert ingest.app.test_client().get(f"/navigation/?resource={urn}&down=1").status_code == 200


# ---- elasticsearch ------------------------------------------------------------

def test_when_elasticsearch_is_down_the_texts_wait_for_the_next_run(ingest):
    from app.ingestion import pipeline

    add(ingest, "a", make_corpus(ingest.tmp / "a"))
    ingest.es.down = True
    report = run("a")
    assert report["errors"] and report["errors"][0].startswith("index:")
    assert collection(f"{AUTHOR}.w1.a-grc1") is not None
    ingest.es.down = False
    report = pipeline.index("a", workers=0)
    assert report["index"]["texts"] == 2 and len(ingest.es.live(ALIAS)) == 2


def test_the_index_needs_the_icu_plugin(ingest, monkeypatch):
    add(ingest, "a", make_corpus(ingest.tmp / "a"))
    monkeypatch.setattr(ingest.es.cat, "plugins_installed", ())
    assert "analysis-icu" in run("a")["errors"][0]


def test_a_rebuild_fills_a_new_index_and_switches_the_alias(ingest):
    from app.ingestion import pipeline

    add(ingest, "a", make_corpus(ingest.tmp / "a"))
    run("a")
    (old,) = ingest.es.aliases[ALIAS]
    ingest.es.docs[old]["orphan"] = {"text_urn": "gone"}
    report = pipeline.index(full=True, workers=0)
    (new,) = ingest.es.aliases[ALIAS]
    assert new != old and report["index"]["documents"] == 2 and "orphan" not in ingest.es.live(ALIAS)


def test_a_changed_mapping_asks_for_a_rebuild(ingest):
    from app.ingestion import pipeline

    add(ingest, "a", make_corpus(ingest.tmp / "a"))
    run("a")
    (index,) = ingest.es.aliases[ALIAS]
    ingest.es.meta[index] = {"mapping": "older"}
    with pytest.raises(Exception, match="rebuild"):
        pipeline.index("a", workers=0)


# ---- lemmas -------------------------------------------------------------------

def test_tokens_keep_the_ref_of_their_leaf():
    from app.ingestion import lemmas

    tokens = lemmas.with_refs([["Ἐν", "ἐν", "r"], ["ἀρχῇ", "ἀρχή", "n"], ["ἦν", "εἰμί", "v"], [".", ".", "u"]],
                              "Ἐν ἀρχῇ\nἦν.", [("1.1", "Ἐν ἀρχῇ"), ("1.2", "ἦν.")])
    assert [token[3] for token in tokens] == ["1.1", "1.1", "1.2", "1.2"]
    assert lemmas.stacked(tokens) == "Ἐν|ἐν|r|1.1 ἀρχῇ|ἀρχή|n|1.1 ἦν|εἰμί|v|1.2"


def test_lemmas_are_tagged_once_and_sent_to_the_index(ingest, monkeypatch):
    from app.ingestion import lemmas, pipeline, taggers

    calls = []

    def fake_run(tasks, progress=None, shard=200, specs=None):
        calls.append({model: len(items) for model, items in tasks.items()})
        for model, items in tasks.items():
            for name, text in items.items():
                lemmas.store(model, name, [[word, word.upper(), "x"] for word in text.split()])
        return sum(len(items) for items in tasks.values()), []

    monkeypatch.setattr(lemmas, "run", fake_run)
    add(ingest, "a", make_corpus(ingest.tmp / "a"))
    report = run("a", with_lemmas=True)
    assert report["next"] == [{"corpus": "a", "action": "lemmas", "options": {}}] and calls == []
    report = pipeline.tag("a")
    assert report["lemmas"]["tagged"] == 2 and calls == [{taggers.key_of("grc"): 2}]
    doc = docs_of(ingest, f"{AUTHOR}.w1.a-grc1")[0]
    assert doc["annotations"][0]["ref"] == "1.1" and "|" in doc["tokens"]

    pipeline.tag("a")
    assert len(calls) == 1
    run("a", force=True, with_lemmas=True)
    pipeline.tag("a")
    assert len(calls) == 1 and docs_of(ingest, f"{AUTHOR}.w1.a-grc1")[0]["tokens"] == doc["tokens"]


def test_results_tagged_elsewhere_can_be_brought_back(ingest, monkeypatch):
    import json

    from app.ingestion import jobs, lemmas, pipeline, taggers

    monkeypatch.delenv("LEMMA_PYTHON", raising=False)
    add(ingest, "a", make_corpus(ingest.tmp / "a", works=("w1",)))
    run("a")
    rows = pipeline.pending_rows()
    (name,) = lemmas.write_tasks(str(ingest.tmp / "tasks"), pipeline.lemma_tasks(rows, pipeline.corpus_names()))
    key = taggers.key_of("grc")
    assert os.path.basename(name) == f"{key}_0000.jsonl"
    with open(name, encoding="utf-8") as tasks, open(name + ".out", "w", encoding="utf-8") as out:
        for line in tasks:
            task = json.loads(line)
            out.write(json.dumps({"key": task["key"], "model": key, "tokens": [[w, w, "x"] for w in task["text"].split()]}) + "\n")
    assert lemmas.import_results(str(ingest.tmp / "tasks" / "*.out")) == 1
    job = jobs.execute(jobs.enqueue("a", "lemmas", {"stored": True}))
    assert job.status == "done" and job.report["lemmas"]["documents"] == 1
    assert docs_of(ingest, f"{AUTHOR}.w1.a-grc1")[0]["tokens"]


def test_lemmas_without_their_python_say_so(ingest, monkeypatch):
    from app.ingestion import pipeline

    monkeypatch.delenv("LEMMA_PYTHON", raising=False)
    add(ingest, "a", make_corpus(ingest.tmp / "a"))
    run("a", with_lemmas=True)
    report = pipeline.tag("a")
    assert "LEMMA_PYTHON" in report["errors"][0]


# ---- git sources --------------------------------------------------------------

def git(folder, *args):
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.org", *args], cwd=folder, check=True, capture_output=True)


def test_a_git_source_can_be_read_at_a_given_commit(ingest):
    from app.ingestion import pipeline, sources

    repo = make_corpus(ingest.tmp / "repo", works=("w1",))
    git(repo, "init", "-q")
    git(repo, "add", ".")
    git(repo, "commit", "-q", "-m", "one")
    first = sources.head(str(repo))
    make_corpus(repo)
    git(repo, "add", ".")
    git(repo, "commit", "-q", "-m", "two")

    pipeline.save_corpus("g", f"file://{repo}", "catalog.xml")
    report = run("g", ref=first)
    assert report["commit"] == first and report["texts"]["total"] == 1
    report = run("g")
    assert report["commit"] == sources.head(str(repo)) and report["texts"]["added"] == 1 and report["texts"]["unchanged"] == 1
    report = run("g", ref=first[:10])
    assert report["texts"]["removed"] == 1 and collection(f"{AUTHOR}.w2.a-grc1") is None


def test_a_ref_needs_a_git_url(ingest):
    from app.ingestion import sources

    add(ingest, "a", make_corpus(ingest.tmp / "a"))
    with pytest.raises(sources.SourceError, match="file://"):
        run("a", ref="main")
