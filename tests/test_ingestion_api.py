import io

import pytest

from ingestion_samples import make_corpus, tei
from test_ingestion import ALIAS, AUTHOR, add, collection, ingest, run  # noqa: F401

TOKEN = "secret-token"
AUTH = {"Authorization": f"Bearer {TOKEN}"}


@pytest.fixture
def api(ingest, monkeypatch):  # noqa: F811
    monkeypatch.setenv("INGEST_TOKEN", TOKEN)
    monkeypatch.setenv("INGEST_WORKERS", "0")
    ingest.client = ingest.app.test_client()
    return ingest


# ---- jobs ---------------------------------------------------------------------

def test_a_queued_job_is_run_by_the_worker_and_keeps_its_report(api):
    from app.ingestion import jobs

    add(api, "a", make_corpus(api.tmp / "a"))
    job = jobs.enqueue("a", "run", {"workers": 0})
    assert job.status == "queued" and jobs.status() == {"staging": False, "job": None, "queued": 1}
    seen = []
    done = jobs.execute(job, lambda step, done, total: seen.append((step, jobs.status()["staging"])))
    assert done.status == "done" and done.report["texts"]["added"] == 2 and done.finished is not None
    assert ("validate", True) in seen and [step for step, _ in seen][:2] == ["fetch", "scan"]
    assert jobs.status()["staging"] is False and jobs.run_next() is None


def test_a_job_that_breaks_is_marked_failed_with_the_reason(api):
    from app.ingestion import jobs

    add(api, "a", api.tmp / "nowhere")
    job = jobs.execute(jobs.enqueue("a"))
    assert job.status == "failed" and "source folder not found" in job.error


def test_only_one_ingestion_runs_at_a_time(api):
    from app.ingestion import jobs

    add(api, "a", make_corpus(api.tmp / "a"))
    with jobs.lock():
        assert jobs.busy() is True
        with pytest.raises(jobs.Busy):
            jobs.execute(jobs.enqueue("a"))
    assert jobs.busy() is False


def test_a_job_left_running_by_a_crash_is_closed_by_the_next_one(api):
    from app.ingestion import jobs
    from app.ingestion.models import Job

    add(api, "a", make_corpus(api.tmp / "a"))
    ghost = Job(corpus="a", action="run", status="running")
    api.db.session.add(ghost)
    api.db.session.commit()
    assert jobs.status()["staging"] is False
    jobs.execute(jobs.enqueue("a", "run", {"workers": 0}))
    assert api.db.session.get(Job, ghost.id).status == "failed"


def test_the_worker_empties_the_queue(api):
    from app.ingestion import jobs
    from app.ingestion.models import Job

    add(api, "a", make_corpus(api.tmp / "a"))
    jobs.enqueue("a", "run", {"workers": 0})
    jobs.enqueue("a", "index")
    jobs.work(once=True)
    assert [job.status for job in Job.query.order_by(Job.id)] == ["done", "done"]


def test_a_worker_that_starts_closes_what_a_crash_left_running(api):
    from app.ingestion import jobs
    from app.ingestion.models import Job

    ghost = Job(action="index", status="running")
    api.db.session.add(ghost)
    api.db.session.commit()
    jobs.work(once=True)
    ghost = api.db.session.get(Job, ghost.id)
    assert ghost.status == "failed" and ghost.error == "interrupted"


def test_asking_twice_for_the_same_thing_queues_one_job(api):
    from app.ingestion import jobs
    from app.ingestion.models import Job

    add(api, "a", make_corpus(api.tmp / "a"))
    first = jobs.enqueue("a", "check")
    assert jobs.enqueue("a", "check").id == first.id
    assert jobs.enqueue("a", "run").id != first.id
    assert jobs.enqueue("a", "run", {"force": True}).id != jobs.enqueue("a", "run").id
    assert Job.query.count() == 3


# ---- progress -----------------------------------------------------------------

def test_a_running_job_says_where_it_is(api):
    from app.ingestion import jobs
    from app.ingestion.models import Job

    add(api, "a", make_corpus(api.tmp / "a"))
    job = jobs.enqueue("a", "run", {"workers": 0})
    names = ["fetch", "scan", "validate", "catalog", "chunks", "index"]
    assert job.json()["steps"] == names and job.json()["percent"] == 0 and job.json()["position"] == 0
    seen, reports = {}, {}

    def listener(step, done, total):
        seen.setdefault(step, jobs.status()["job"])
        reports.setdefault(step, dict(api.db.session.get(Job, job.id).report or {}))

    done = jobs.execute(job, listener)
    assert list(seen) == names and [seen[step]["position"] for step in names] == [1, 2, 3, 4, 5, 6]
    percents = [seen[step]["percent"] for step in names]
    assert percents == sorted(set(percents)) and percents[0] == 0 and percents[-1] < 100
    assert seen["validate"]["total"] == 2 and seen["validate"]["step_percent"] == 0 and seen["validate"]["eta"] is None
    assert seen["catalog"]["step_percent"] is None and seen["chunks"]["elapsed"] is not None
    assert "texts" not in reports["scan"] and reports["validate"]["texts"] == {"added": 2, "total": 2}
    assert reports["index"]["chunks"]["texts"] == 2 and "index" not in reports["index"]
    final = done.json(full=True)
    assert final["percent"] == 100 and final["eta"] is None and final["report"]["index"]["texts"] == 2
    assert final["done"] == final["total"] == 2 and final["step_percent"] == 100


def test_a_job_that_breaks_keeps_what_it_had_found(api):
    from app.ingestion import jobs, pipeline

    add(api, "a", make_corpus(api.tmp / "a"))

    def boom(*args, **kwargs):
        raise RuntimeError("no more room")

    job = jobs.enqueue("a", "run", {"workers": 0})
    original, pipeline.derive = pipeline.derive, boom
    try:
        job = jobs.execute(job)
    finally:
        pipeline.derive = original
    data = job.json(full=True)
    assert data["status"] == "failed" and "no more room" in data["error"] and data["step"] == "catalog"
    assert data["report"]["texts"] == {"added": 2, "total": 2} and 0 < data["percent"] < 100


def test_progress_gives_a_percentage_and_the_time_left_in_the_step():
    from datetime import datetime, timedelta
    from types import SimpleNamespace

    from app.ingestion.progress import progress, steps

    start = datetime(2026, 1, 1, 12, 0, 0)
    job = SimpleNamespace(action="run", options={"lemmas": True}, status="running", step="chunks", done=25, total=100,
                          started=start, stepped=start + timedelta(seconds=60), moved=start + timedelta(seconds=160), finished=None)
    data = progress(job, start + timedelta(seconds=160))
    assert data["steps"] == ["fetch", "scan", "validate", "catalog", "chunks", "index", "lemmas"]
    assert data["position"] == 5 and data["step_percent"] == 25 and data["percent"] == 19
    assert data["eta"] == 300 and data["elapsed"] == 160 and data["step_elapsed"] == 100
    assert progress(job, start + timedelta(seconds=170))["eta"] == 290
    assert progress(job, start + timedelta(seconds=181))["eta"] is None
    job.done = 99
    assert progress(job, start + timedelta(seconds=160))["eta"] == 1
    assert progress(job, start + timedelta(seconds=161))["eta"] is None

    job.done = 0
    assert progress(job, start + timedelta(seconds=160))["eta"] is None
    job.status, job.finished = "done", start + timedelta(seconds=200)
    data = progress(job, start + timedelta(seconds=999))
    assert data["percent"] == 100 and data["elapsed"] == 200 and data["eta"] is None

    assert steps("run", {"index": False}) == ["fetch", "scan", "validate", "catalog", "chunks"]
    assert steps("run", {"index": False, "lemmas": True})[-1] == "chunks"
    assert steps("check") == ["fetch", "scan"] and steps("remove") == ["catalog", "index"] and steps("nope") == []


# ---- admin api ----------------------------------------------------------------

def test_the_status_is_public_and_the_rest_needs_the_token(api, monkeypatch):
    assert api.client.get("/ingestion/status").get_json() == {"staging": False, "job": None, "queued": 0}
    assert api.client.get("/ingestion/corpora").status_code == 401
    assert api.client.get("/ingestion/corpora", headers={"Authorization": "Bearer nope"}).status_code == 401
    assert api.client.get("/ingestion/corpora", headers=AUTH).get_json() == {"corpora": []}
    assert api.client.get("/ingestion/corpora", headers={"X-Ingest-Token": TOKEN}).status_code == 200
    monkeypatch.delenv("INGEST_TOKEN")
    assert api.client.get("/ingestion/corpora", headers=AUTH).status_code == 401
    assert api.client.get("/ingestion/status").status_code == 200


def test_the_status_answers_even_when_ingestion_was_never_set_up(api):
    api.db.drop_all()
    assert api.client.get("/ingestion/status").get_json() == {"staging": False, "job": None, "queued": 0}
    assert not (api.tmp / "ingest").exists()


def test_a_corpus_is_registered_run_and_followed_through_the_api(api, monkeypatch):
    from app.ingestion import jobs

    monkeypatch.setenv("INGEST_AUTO_CITE_WORDS", "0")
    folder = make_corpus(api.tmp / "a", files={"w2": tei(f"{AUTHOR}.w2.a-grc1", refs=False)})
    body = {"name": "a", "source": str(folder), "catalog": "catalog.xml", "kind": "partner"}
    saved = api.client.post("/ingestion/corpora", json=body, headers=AUTH).get_json()
    assert saved["name"] == "a" and saved["kind"] == "partner" and saved["live"] == 0
    assert api.client.post("/ingestion/corpora", json={"name": "b"}, headers=AUTH).status_code == 400
    assert api.client.post("/ingestion/corpora", json={**body, "kind": "nope"}, headers=AUTH).status_code == 400

    queued = api.client.post("/ingestion/corpora/a/run", json={"force": True}, headers=AUTH)
    assert queued.status_code == 202 and queued.get_json()["status"] == "queued"
    assert api.client.post("/ingestion/corpora/zzz/run", headers=AUTH).status_code == 400
    jobs.work(once=True)

    job = api.client.get(f"/ingestion/jobs/{queued.get_json()['id']}", headers=AUTH).get_json()
    assert job["status"] == "done" and job["options"] == {"force": True} and job["report"]["texts"]["invalid"] == 1
    assert [item["id"] for item in api.client.get("/ingestion/jobs", headers=AUTH).get_json()["jobs"]] == [job["id"]]
    (corpus,) = api.client.get("/ingestion/corpora", headers=AUTH).get_json()["corpora"]
    assert corpus["texts"] == {"valid": 1, "invalid": 1} and corpus["live"] == 1 and corpus["indexed"] == 1
    invalid = api.client.get("/ingestion/corpora/a/texts?status=invalid", headers=AUTH).get_json()
    assert invalid["total"] == 1 and invalid["texts"][0]["path"] == "data/tlg0001/w2.xml"
    assert "citation" in invalid["texts"][0]["messages"][0] and invalid["texts"][0]["live"] is False
    assert api.client.get("/ingestion/jobs/999", headers=AUTH).status_code == 404


def test_a_corpus_is_checked_through_the_api(api):
    from app.ingestion import jobs
    from app.ingestion.models import Job

    folder = make_corpus(api.tmp / "a")
    body = {"name": "a", "source": str(folder), "catalog": "catalog.xml"}
    api.client.post("/ingestion/corpora", json=body, headers=AUTH)
    assert api.client.get("/ingestion/corpora/a", headers=AUTH).get_json()["check"] is None
    assert api.client.get("/ingestion/corpora/zzz", headers=AUTH).status_code == 400
    assert api.client.post("/ingestion/corpora/a/check").status_code == 401

    queued = api.client.post("/ingestion/corpora/a/check", headers=AUTH)
    assert queued.status_code == 202 and queued.get_json()["action"] == "check"
    assert queued.get_json()["steps"] == ["fetch", "scan"]
    seen = []
    jobs.execute(Job.query.filter_by(status="queued").one(), lambda *step: seen.append(jobs.status()))
    assert seen and all(state["staging"] is False and state["job"]["action"] == "check" for state in seen)
    corpus = api.client.get("/ingestion/corpora/a", headers=AUTH).get_json()
    assert corpus["check"]["added"] == 2 and corpus["check"]["current"] is False and corpus["check"]["job"] == queued.get_json()["id"]
    assert corpus["live"] == 0 and corpus["texts"] == {}
    report = api.client.get(f"/ingestion/jobs/{queued.get_json()['id']}", headers=AUTH).get_json()["report"]
    assert [item["path"] for item in report["changes"]] == ["data/tlg0001/w1.xml", "data/tlg0001/w2.xml"]

    api.client.post("/ingestion/corpora/a/run", headers=AUTH)
    jobs.work(once=True)
    corpus = api.client.get("/ingestion/corpora/a", headers=AUTH).get_json()
    assert corpus["check"]["current"] is True and corpus["check"]["added"] == 0
    assert corpus["live"] == 2 and corpus["chunked"] == 2 and corpus["indexed"] == 2

    api.client.post("/ingestion/corpora", json={**body, "only": "data/tlg0001/w1*"}, headers=AUTH)
    assert api.client.get("/ingestion/corpora/a", headers=AUTH).get_json()["check"] is None


def test_a_title_is_picked_through_the_api_and_the_search_follows(api):
    from app.ingestion import jobs
    from test_ingestion import two_corpora

    two_corpora(api)
    run("a")
    run("b")
    titles = api.client.get("/ingestion/titles", headers=AUTH).get_json()["titles"]
    assert {item["identifier"] for item in titles} == {AUTHOR, f"{AUTHOR}.w2"}
    picked = api.client.put("/ingestion/titles", json={"identifier": AUTHOR, "title": "The Author"}, headers=AUTH)
    assert picked.get_json()["title"] == "The Author"
    jobs.work(once=True)
    assert {doc["author"]["name"] for doc in api.es.live(ALIAS).values()} == {"The Author"}
    assert api.client.put("/ingestion/titles", json={"identifier": "nope", "title": "x"}, headers=AUTH).status_code == 400


def test_a_corpus_is_removed_through_the_api(api):
    from app.ingestion import jobs

    add(api, "a", make_corpus(api.tmp / "a"))
    run("a")
    assert api.client.delete("/ingestion/corpora/a", headers=AUTH).status_code == 202
    jobs.work(once=True)
    assert api.client.get("/ingestion/corpora", headers=AUTH).get_json() == {"corpora": []}
    assert collection(AUTHOR) is None and api.es.live(ALIAS) == {}


def test_a_file_can_be_previewed_without_being_ingested(api, monkeypatch):
    from dapytains.app.database import Collection

    good = api.client.post("/ingestion/preview", headers=AUTH, content_type="multipart/form-data",
                           data={"file": (io.BytesIO(tei("urn:x:1", marker="δοκιμή").encode("utf-8")), "one.xml")}).get_json()
    assert good["status"] == "valid" and good["lang"] == "grc"
    assert good["trees"][0] == {"tree": "default", "default": True, "top": 2, "units": 8,
                                "first": [{"ref": "1", "type": "book"}, {"ref": "2", "type": "book"}]}
    assert good["chunks"][0]["start"] == "1.1" and "δοκιμή" in good["chunks"][0]["text"] and "<" in good["chunks"][0]["html"]

    monkeypatch.setenv("INGEST_AUTO_CITE_WORDS", "0")
    bare = {"file": (io.BytesIO(tei("urn:x:1", refs=False).encode("utf-8")), "two.xml")}
    bad = api.client.post("/ingestion/preview", headers=AUTH, content_type="multipart/form-data", data=bare).get_json()
    assert bad["status"] == "invalid" and bad["trees"] == [] and "citation" in bad["messages"][0]
    assert api.client.post("/ingestion/preview", headers=AUTH).status_code == 400
    assert Collection.query.count() == 0


def test_chunks_of_an_unknown_text_are_a_404(api):
    assert api.client.get("/chunks/?resource=nope").status_code == 404
    assert api.client.get("/chunks/").status_code == 400


# ---- command line -------------------------------------------------------------

def test_the_commands_cover_a_whole_ingestion(api):
    folder = make_corpus(api.tmp / "a", files={"w2": tei(f"{AUTHOR}.w2.a-grc1", extra="<nonsense>x</nonsense>")})
    runner = api.app.test_cli_runner()

    added = runner.invoke(args=["ingest", "add", "a", str(folder), "--catalog", "catalog.xml"])
    assert added.exit_code == 0 and "corpus a saved" in added.output
    checked = runner.invoke(args=["ingest", "check", "a"])
    assert checked.exit_code == 0, checked.output
    assert "added 2" in checked.output and "added data/tlg0001/w1.xml" in checked.output and "not up to date" in checked.output
    ran = runner.invoke(args=["ingest", "run", "a", "--workers", "0"])
    assert ran.exit_code == 0, ran.output
    assert "added 2" in ran.output and "invalid data/tlg0001/w2.xml" in ran.output and "job 2 done" in ran.output

    listed = runner.invoke(args=["ingest", "list"])
    assert "invalid 1, valid 1 | live 1 | indexed 1" in listed.output and "up to date, seen by job 2" in listed.output
    shown = runner.invoke(args=["ingest", "status", "a", "--show", "invalid"])
    assert "data/tlg0001/w2.xml" in shown.output and "schema" in shown.output
    previewed = runner.invoke(args=["ingest", "preview", str(folder / "data/tlg0001/w1.xml")])
    assert "w1.xml: valid" in previewed.output and "tree default (default): 2 top units" in previewed.output
    assert runner.invoke(args=["ingest", "run", "zzz"]).exit_code != 0
    removed = runner.invoke(args=["ingest", "remove", "a", "--yes"])
    assert removed.exit_code == 0 and collection(AUTHOR) is None


# ---- validation ---------------------------------------------------------------

def test_the_schematron_rules_are_checked_too(tmp_path):
    from app.ingestion.prepare import prepare_text

    broken = tei("urn:x:1", extra='<sp who="#nobody"><speaker>A</speaker><p>x</p></sp>')
    source = tmp_path / "sp.xml"
    source.write_text(broken, encoding="utf-8")
    result = prepare_text({"identifier": "x", "source": str(source), "target": str(tmp_path / "out" / "sp.xml")})
    assert result["status"] == "invalid" and any(message.startswith("rule:") for message in result["messages"])
    assert not (tmp_path / "out").exists()


def test_a_file_that_is_not_tei_is_invalid(tmp_path):
    from app.ingestion.prepare import prepare_text

    source = tmp_path / "x.xml"
    source.write_text("<collection/>", encoding="utf-8")
    result = prepare_text({"identifier": "x", "source": str(source), "target": str(tmp_path / "out" / "x.xml")})
    assert result["status"] == "invalid" and "TEI" in result["messages"][0]


def test_a_text_that_takes_too_long_is_stopped(tmp_path, monkeypatch):
    import time

    from app.ingestion import export

    def slow(*args, **kwargs):
        while True:
            try:
                time.sleep(0.05)
            except Exception:
                pass
        yield

    source = tmp_path / "x.xml"
    source.write_text(tei("urn:x:1"), encoding="utf-8")
    monkeypatch.setattr(export, "chunk_documents", slow)
    result = export.derive_text({"identifier": "urn:x:1", "filepath": str(source), "docs": str(tmp_path / "x.jsonl.gz"),
                                 "base": {}, "timeout": 1})
    assert result["status"] == "error" and "stopped after 1 s" in result["messages"][0]
    assert not (tmp_path / "x.jsonl.gz").exists() and not (tmp_path / "x.jsonl.gz.part").exists()


def test_preview_runs_inside_the_saxon_lock(api, monkeypatch):
    """The preview runs Saxon in a request thread: it must take dapytains' Saxon lock like document requests"""
    from contextlib import contextmanager

    from app.ingestion import routes

    state = {"inside": False, "seen_inside": None}

    @contextmanager
    def spy():
        state["inside"] = True
        try:
            yield
        finally:
            state["inside"] = False

    def fake_preview(path, corpus=None, chunks=2):
        state["seen_inside"] = state["inside"]
        return {"status": "valid"}

    monkeypatch.setattr(routes, "saxon_thread", spy)
    monkeypatch.setattr(routes, "preview", fake_preview)
    answer = api.client.post("/ingestion/preview", headers=AUTH, content_type="multipart/form-data",
                             data={"file": (io.BytesIO(tei("urn:x:1").encode("utf-8")), "one.xml")})
    assert answer.status_code == 200 and state["seen_inside"] is True
