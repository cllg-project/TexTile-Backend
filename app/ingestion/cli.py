import json
import os
import time
from datetime import datetime
from urllib.parse import parse_qs

import click
from flask import current_app

from dapytains.app.database import db

from . import catalog, config, jobs, lemmas, pipeline, sources, taggers
from .models import Corpus, Job, Text
from .preview import preview as preview_file


@click.group("ingest")
def ingest_group():
    """Ingest corpora"""
    return


def fail(error: Exception):
    raise click.ClickException(str(error))


def show_progress(step: str, done: int, total: int) -> None:
    click.echo(f"  {step} {done}/{total}" if total else f"  {step}")


def clock(seconds) -> str:
    if seconds is None:
        return ""
    return f"{seconds // 3600}h{seconds % 3600 // 60:02d}" if seconds >= 3600 else f"{seconds // 60}m{seconds % 60:02d}"


def show_report(job: Job) -> None:
    report = job.report or {}
    texts = report.get("texts") or {}
    if texts:
        click.echo("texts: " + ", ".join(f"{key} {value}" for key, value in sorted(texts.items())))
    for item in (report.get("try") or {}).get("tokens") or []:
        click.echo("  " + " ".join(str(part) for part in item))
    for key in ("catalog", "chunks", "index", "lemmas"):
        part = {name: value for name, value in (report.get(key) or {}).items() if not isinstance(value, (list, dict))}
        if part:
            click.echo(f"{key}: " + ", ".join(f"{name} {value}" for name, value in part.items()))
    for item in (report.get("catalog") or {}).get("duplicates") or []:
        click.echo(f"  same id twice: {item['identifier']} kept {item['kept']!r} ignored {item['ignored']!r}")
    for name in (report.get("catalog") or {}).get("root_shared_with") or []:
        click.echo(f"  the root id of this corpus is also the root of {name}")
    for path in report.get("unlisted") or []:
        click.echo(f"  not in the catalog: {path}")
    for item in (report.get("changes") or [])[:30]:
        click.echo(f"  {item['change']} {item['path'] or item['identifier']}")
    if "current" in report:
        waiting = [f"{report[key]} {label}" for key, label in (("outdated", "to cut again"), ("unindexed", "to index")) if report.get(key)]
        click.echo("up to date" if report["current"] else "not up to date" + (": " + ", ".join(waiting) if waiting else ""))
    for item in (report.get("problems") or [])[:30]:
        click.echo(f"  {item['status']} {item['path'] or item['identifier']}: {'; '.join(item['messages'][:2])}")
    for item in ((report.get("chunks") or {}).get("failed") or [])[:30]:
        click.echo(f"  no chunks {item['identifier']}: {'; '.join(item['messages'][:1])}")
    if report.get("seconds"):
        click.echo("seconds: " + ", ".join(f"{key} {value}" for key, value in report["seconds"].items()))
    click.echo(f"job {job.id} {job.status}" + (f": {job.error.splitlines()[0]}" if job.error else ""))


def launch(corpus, action, options, queue):
    db.create_all()
    try:
        job = jobs.enqueue(corpus, action, options)
        if queue:
            click.echo(f"job {job.id} queued, flask ingest worker runs it")
            return
        job = jobs.execute(job, show_progress)
    except (pipeline.IngestError, jobs.Busy) as error:
        fail(error)
    show_report(job)
    if job.status != "done":
        raise SystemExit(1)
    for job_id in (job.report or {}).get("queued") or []:
        follow = db.session.get(Job, job_id)
        if jobs.lane_of(follow.action) == "lemmas" and not lemmas.available():
            click.echo(f"job {follow.id} {follow.action} queued, the lemma worker runs it")
            continue
        try:
            follow = jobs.execute(follow, show_progress)
        except jobs.Busy as error:
            click.echo(f"job {follow.id} {follow.action} queued, {error}")
            continue
        show_report(follow)


@ingest_group.command("add")
@click.argument("name")
@click.argument("source")
@click.option("--catalog", "catalog_path", default="", help="Catalog file inside the corpus, none to build one from the TEI headers")
@click.option("--kind", default="internal", type=click.Choice(config.KINDS), help="Who owns the corpus")
@click.option("--ref", default=None, help="Branch, tag or commit to use")
@click.option("--xsl", multiple=True, help="Adaptation stylesheet, can be given several times")
@click.option("--param", multiple=True, help="Stylesheet parameter as name=value")
@click.option("--rank", type=int, default=None, help="Lower rank wins when titles differ")
@click.option("--only", default=None, help="Only take the texts whose path matches, for example data/tlg2062/*")
@click.option("--lemmas/--no-lemmas", "with_lemmas", default=None, help="Tag lemma and pos after each ingestion")
@click.option("--model", "model", multiple=True, help="Lemma model for a language as lang=model, can be given several times")
def add(name, source, catalog_path, kind, ref, xsl, param, rank, only, with_lemmas, model):
    """Register a corpus or change its settings"""
    params = dict(item.split("=", 1) for item in param if "=" in item)
    with current_app.app_context():
        db.create_all()
        try:
            models = dict(item.split("=", 1) for item in model if "=" in item) if model else None
            corpus = pipeline.save_corpus(name, source, catalog_path, kind=kind, ref=ref, xsl=list(xsl), params=params, rank=rank,
                                          only=only, with_lemmas=with_lemmas, models=models)
        except pipeline.IngestError as error:
            fail(error)
        click.echo(f"corpus {corpus.name} saved with rank {corpus.rank}")


@ingest_group.command("list")
def list_corpora():
    """List the corpora"""
    with current_app.app_context():
        for corpus in Corpus.query.order_by(Corpus.rank, Corpus.id):
            data = pipeline.summary(corpus)
            counts = ", ".join(f"{key} {value}" for key, value in sorted(data["texts"].items())) or "no text yet"
            click.echo(f"{corpus.name} [{corpus.kind}, rank {corpus.rank}] {corpus.source} @ {(corpus.commit or '-')[:10]}")
            click.echo(f"  {counts} | live {data['live']} | indexed {data['indexed']}")
            if data["check"]:
                click.echo(f"  {'up to date' if data['check']['current'] else 'not up to date'}, seen by job {data['check']['job']}")


@ingest_group.command("run")
@click.argument("name")
@click.option("--ref", default=None, help="Branch, tag or commit to use for this run")
@click.option("--workers", type=int, default=None, help="Number of processes")
@click.option("--force", is_flag=True, help="Process every text again")
@click.option("--no-index", is_flag=True, help="Skip elasticsearch")
@click.option("--lemmas/--no-lemmas", "with_lemmas", default=None, help="Tag lemma and pos after indexing, the corpus setting by default")
@click.option("--queue", is_flag=True, help="Only queue the job for the worker")
def run(name, ref, workers, force, no_index, with_lemmas, queue):
    """Ingest what changed in a corpus"""
    options = {"force": force, "index": not no_index}
    if with_lemmas is not None:
        options["lemmas"] = with_lemmas
    if ref:
        options["ref"] = ref
    if workers is not None:
        options["workers"] = workers
    with current_app.app_context():
        launch(name, "run", options, queue)


@ingest_group.command("check")
@click.argument("name")
@click.option("--ref", default=None, help="Branch, tag or commit to compare with")
@click.option("--queue", is_flag=True, help="Only queue the job for the worker")
def check(name, ref, queue):
    """Say what a run would change, nothing is ingested"""
    with current_app.app_context():
        launch(name, "check", {"ref": ref} if ref else {}, queue)


@ingest_group.command("upload")
@click.argument("name")
@click.argument("path", type=click.Path(exists=True, dir_okay=False))
@click.option("--run", "then_run", is_flag=True, help="Ingest right after, instead of only checking")
@click.option("--queue", is_flag=True, help="Only queue the job for the worker")
def upload(name, path, then_run, queue):
    """Send a new zip for a corpus whose source is upload"""
    with current_app.app_context():
        try:
            corpus = pipeline.get_corpus(name)
            if corpus.source != config.UPLOAD:
                raise pipeline.IngestError("this corpus reads its texts from its source, not from a zip")
            with open(path, "rb") as handle:
                info = sources.store_zip(name, handle, corpus.commit)
        except (pipeline.IngestError, sources.SourceError) as error:
            fail(error)
        click.echo(f"zip {info['sha'][:12]}: {info['xml']} xml files, {info['size']} bytes")
        if info["same"]:
            click.echo("same zip as the one ingested, nothing to do")
            return
        launch(name, "run" if then_run else "check", {}, queue)


@ingest_group.command("refresh")
@click.argument("identifiers", nargs=-1)
@click.option("--queue", is_flag=True, help="Only queue the job for the worker")
def refresh(identifiers, queue):
    """Send the metadata of these collections and of what is below them to the search again"""
    with current_app.app_context():
        launch(None, "refresh", {"nodes": list(identifiers)} if identifiers else {}, queue)


@ingest_group.command("index")
@click.argument("name", required=False)
@click.option("--rebuild", is_flag=True, help="Build a new index and switch the alias")
@click.option("--queue", is_flag=True, help="Only queue the job for the worker")
def index(name, rebuild, queue):
    """Send the chunks to elasticsearch"""
    with current_app.app_context():
        launch(None if rebuild else name, "index", {"rebuild": rebuild}, queue)


@ingest_group.command("lemmas")
@click.argument("name", required=False)
@click.option("--export", "export_dir", default=None, help="Write the task files there instead of tagging")
@click.option("--import", "import_glob", default=None, help="Read result files, a glob is fine")
@click.option("--again", is_flag=True, help="Tag again every text with the chosen models, even the ones already tagged")
@click.option("--outdated", is_flag=True, help="Also tag again the texts tagged with another model than the chosen one")
@click.option("--queue", is_flag=True, help="Only queue the job for the worker")
def lemma_command(name, export_dir, import_glob, again, outdated, queue):
    """Tag lemma and pos of the chunks"""
    with current_app.app_context():
        if export_dir:
            try:
                corpus = pipeline.get_corpus(name) if name else None
            except pipeline.IngestError as error:
                fail(error)
            rows = pipeline.untagged(corpus, again, outdated)
            tasks = pipeline.lemma_tasks(rows, pipeline.corpus_names(), again)
            files = lemmas.write_tasks(export_dir, tasks)
            for key, spec in taggers.specs(tasks).items():
                with open(os.path.join(export_dir, f"{key}.json"), "w", encoding="utf-8") as out:
                    json.dump(spec, out)
            click.echo(f"{sum(len(items) for items in tasks.values())} chunks to tag in {len(files)} files")
            return
        if import_glob:
            click.echo(f"{lemmas.import_results(import_glob)} results stored")
        options = {"stored": bool(import_glob)}
        for key, value in (("again", again), ("outdated", outdated)):
            if value and not import_glob:
                options[key] = True
        launch(name, "lemmas", options, queue)


@ingest_group.command("remove")
@click.argument("name")
@click.option("--yes", is_flag=True, help="Do not ask")
def remove(name, yes):
    """Remove a corpus and what only it brought"""
    if not yes:
        click.confirm(f"Remove the corpus {name} and its texts", abort=True)
    with current_app.app_context():
        launch(name, "remove", {}, False)


@ingest_group.command("status")
@click.argument("name")
@click.option("--show", default=None, help="List the texts with this status, for example invalid")
def status(name, show):
    """Show the state of the texts of a corpus"""
    with current_app.app_context():
        try:
            corpus = pipeline.get_corpus(name)
        except pipeline.IngestError as error:
            fail(error)
        data = pipeline.summary(corpus)
        click.echo(", ".join(f"{key} {value}" for key, value in sorted(data["texts"].items())) or "no text yet")
        click.echo(f"live {data['live']}, indexed {data['indexed']}")
        if show:
            for row in Text.query.filter_by(corpus_id=corpus.id, status=show).order_by(Text.path):
                click.echo(f"{row.path}  {row.identifier}")
                for line in (row.messages or [])[:5]:
                    click.echo(f"    {line}")


@ingest_group.command("jobs")
@click.option("--limit", default=10, help="How many jobs to show")
def list_jobs(limit):
    """Show the last jobs"""
    with current_app.app_context():
        state = jobs.status()
        job = state["job"]
        click.echo("an ingestion is running" if state["staging"] else f"a {job['action']} job is running" if job else "nothing is running")
        for job in Job.query.order_by(Job.id.desc()).limit(limit):
            data = job.json()
            where = ""
            if job.status == "running":
                left = f", about {clock(data['eta'])} left in this step" if data["eta"] is not None else ""
                where = f"{data['percent']}% step {data['position']}/{len(data['steps'])} {job.step} {job.done}/{job.total}{left}"
            click.echo(f"{job.id} {job.action} {job.corpus or '-'} {job.status} {where}".rstrip())


@ingest_group.command("job")
@click.argument("job_id", type=int)
def show_job(job_id):
    """Show the report of a job"""
    with current_app.app_context():
        job = db.session.get(Job, job_id)
        if job is None:
            fail(ValueError("unknown job"))
        click.echo(json.dumps(job.json(full=True), ensure_ascii=False, indent=2))


@ingest_group.command("worker")
@click.option("--once", is_flag=True, help="Stop when the queue is empty")
@click.option("--poll", default=5.0, help="Seconds between two looks at the queue")
@click.option("--lane", type=click.Choice(jobs.LANES), default=None, help="Only the jobs of this lane, both by default")
def worker(once, poll, lane):
    """Run the queued jobs one after the other"""
    seen = {}

    def now() -> str:
        return datetime.now().strftime("%H:%M:%S")

    def listener(step: str, done: int, total: int) -> None:
        part = int(10 * done / total) if total else 0
        if (step, part) != (seen.get("step"), seen.get("part")) or time.time() - seen.get("at", 0) > 30:
            seen.update(step=step, part=part, at=time.time())
            click.echo(f"{now()}  {step} {done}/{total}" if total else f"{now()}  {step}")

    def told(job: Job, finished: bool) -> None:
        if not finished:
            seen.clear()
            click.echo(f"{now()} job {job.id} {job.action}{' ' + job.corpus if job.corpus else ''} started")
            return
        show_report(job)
        spent = int((job.finished - job.started).total_seconds()) if job.finished and job.started else None
        click.echo(f"{now()} job {job.id} {job.status}" + (f" in {clock(spent)}" if spent is not None else "")
                   + (f": {job.error.splitlines()[0]}" if job.error else ""))

    with current_app.app_context():
        db.create_all()
        click.echo(f"{now()} worker ready for {lane or 'all'} jobs, looking every {poll:g} s")
        if lane != "main" and lemmas.available():
            found = lemmas.note_packages()
            click.echo(f"{now()} lemmas with " + (", ".join(f"{name} {value}" for name, value in found.items()) or "no pie-extended found"))
        jobs.work(poll=poll, once=once, lane=lane, listener=listener, told=told)


@ingest_group.group("model")
def model_group():
    """Lemma models"""
    return


@model_group.command("list")
def model_list():
    """List the models and the one used for each language"""
    with current_app.app_context():
        for item in taggers.catalogue():
            click.echo(f"{item['name']} [{item['kind']}, {item['lang']}] {item.get('label') or item.get('base')} {item.get('version') or ''}".rstrip())
        for lang, name in sorted(taggers.chosen().items()):
            click.echo(f"  {lang} uses {name}")


@model_group.command("runs")
def model_runs():
    """List the setups that tagged texts, with versions"""
    with current_app.app_context():
        db.create_all()
        for item in taggers.runs():
            packages = ", ".join(f"{key} {value}" for key, value in item.get("packages", {}).items())
            engines = ", ".join(" ".join([engine["name"], engine.get("version") or (engine.get("revision") or engine.get("sha256") or "")[:8]]).strip()
                                for engine in item.get("engines", []))
            click.echo(f"{item['id']} {item['model']} on {item['device']} batch {item['batch']}"
                       f"{' quantized' if item.get('quantize') else ''}, last {item['last']}")
            click.echo(f"  {engines}")
            click.echo(f"  {packages}")


@model_group.command("add")
@click.argument("name")
@click.argument("files", nargs=-1, type=click.Path(exists=True, dir_okay=False))
@click.option("--lang", required=True, help="Language code of the texts, for example lat")
@click.option("--base", required=True, type=click.Choice(sorted(taggers.BUILTIN)), help="Built in model whose tokenizer is used")
@click.option("--tasks", multiple=True, help="Tasks of each file in order, for example lemma,pos, all of them if left out")
@click.option("--path", "path", default="", help="Engines instead of files, for example <papie:org/repo#variant@commit,lemma,pos>")
@click.option("--note", default="", help="A word about the model")
def model_add(name, files, lang, base, tasks, path, note):
    """Add or replace an uploaded model made of pie model files or of engines"""
    with current_app.app_context():
        db.create_all()
        handles = [open(path, "rb") for path in files]
        try:
            items = [(path, handle, taggers.clean_tasks(tasks[number]) if number < len(tasks) else [])
                     for number, (path, handle) in enumerate(zip(files, handles))]
            row = taggers.save(name, lang, base, items, note, path)
        except taggers.ModelError as error:
            fail(error)
        finally:
            for handle in handles:
                handle.close()
        click.echo(f"model {row.name} saved, version {row.sha[:8]}")


@model_group.command("default")
@click.argument("lang")
@click.argument("name", required=False)
def model_default(lang, name):
    """Pick the model of a language, no name goes back to LEMMA_MODELS"""
    with current_app.app_context():
        db.create_all()
        try:
            found = taggers.set_defaults({lang: name})
        except taggers.ModelError as error:
            fail(error)
        click.echo(f"{lang} uses {found.get(lang.lower(), 'nothing')}")
        tell_outdated()


def tell_outdated(corpus=None) -> None:
    for item in taggers.outdated(corpus):
        if item["kept"]:
            continue
        click.echo(f"{item['corpus']}: {item['texts']} {item['lang']} texts tagged with another model than {item['chosen']['key']}, "
                   f"nothing is tagged again until you run flask ingest lemmas {item['corpus']} --outdated")


@model_group.command("outdated")
@click.argument("name", required=False)
def model_outdated(name):
    """List the texts tagged with another model than the chosen one"""
    with current_app.app_context():
        try:
            corpus = pipeline.get_corpus(name) if name else None
        except pipeline.IngestError as error:
            fail(error)
        for item in taggers.outdated(corpus):
            olds = ", ".join(f"{part['texts']} with {part['key'] or 'no model'}" for part in item["from"])
            click.echo(f"{item['corpus']} {item['lang']}: {olds}, chosen {item['chosen']['key']}{' (kept)' if item['kept'] else ''}")


@model_group.command("keep")
@click.argument("name")
@click.argument("langs", nargs=-1)
def model_keep(name, langs):
    """Keep the lemmas of a corpus as they are after a model change"""
    with current_app.app_context():
        try:
            kept = taggers.keep(pipeline.get_corpus(name), langs or None)
        except pipeline.IngestError as error:
            fail(error)
        for lang, key in sorted(kept.items()):
            click.echo(f"{name} {lang}: texts tagged with other models are kept while {key} is chosen")


@model_group.command("remove")
@click.argument("name")
def model_remove(name):
    """Remove an uploaded model"""
    with current_app.app_context():
        try:
            taggers.remove(name)
        except taggers.ModelError as error:
            fail(error)
        click.echo(f"model {name} removed")


@model_group.command("try")
@click.argument("name")
@click.argument("text")
@click.option("--queue", is_flag=True, help="Only queue the job for the worker")
def model_try(name, text, queue):
    """Tag a short text with a model"""
    with current_app.app_context():
        launch(None, "lemmas", {"try": name, "text": text}, queue)


@ingest_group.command("preview")
@click.argument("path", type=click.Path(exists=True, dir_okay=False))
@click.option("--corpus", "name", default=None, help="Use the stylesheets of this corpus")
@click.option("--full", is_flag=True, help="Print everything as json")
def preview(path, name, full):
    """Check one file without ingesting it"""
    with current_app.app_context():
        try:
            data = preview_file(os.path.abspath(path), pipeline.get_corpus(name) if name else None)
        except pipeline.IngestError as error:
            fail(error)
        if full:
            click.echo(json.dumps(data, ensure_ascii=False, indent=2))
            return
        click.echo(f"{data['file']}: {data['status']}")
        for line in data["messages"] + data["warnings"]:
            click.echo(f"  {line}")
        for tree in data["trees"]:
            first = ", ".join(unit["ref"] for unit in tree["first"])
            click.echo(f"tree {tree['tree']}{' (default)' if tree['default'] else ''}: {tree['top']} top units, {tree['units']} in all, starts with {first}")
        for chunk in data["chunks"]:
            if "error" in chunk:
                click.echo(f"chunks failed: {chunk['error']}")
                continue
            click.echo(f"chunk {chunk['start']} to {chunk['end']} ({chunk['size']} {chunk['unit']}, {chunk['of']} in all): {chunk['title'][:60]}")
            click.echo(f"    {' '.join(chunk['text'].split())[:160]}")


@ingest_group.command("titles")
def titles():
    """List the shared collections whose titles differ"""
    with current_app.app_context():
        for item in catalog.shared_titles(limit=100000):
            mark = " (picked by hand)" if item["picked"] else ""
            click.echo(f"{item['identifier']}: {item['title']}{mark}")
            for corpus, title in item["titles"].items():
                click.echo(f"    {corpus}: {title}")


@ingest_group.command("title")
@click.argument("identifier")
@click.argument("title", required=False)
def title(identifier, title):
    """Pick the title of a collection by hand, no title goes back to the rule"""
    with current_app.app_context():
        try:
            collection = catalog.pick_title(identifier, title)
        except catalog.CatalogError as error:
            fail(error)
        db.session.commit()
        click.echo(f"{collection.identifier}: {collection.title}")
        click.echo("run flask ingest index to refresh the search")


@ingest_group.command("task", hidden=True)
@click.argument("name")
@click.argument("kind", type=click.Choice(["stats", "census", "count", "spread"]))
@click.argument("value", required=False, default="")
def task(name, kind, value):
    from . import counts, indexer, tasks, texts

    started = time.time()
    try:
        with current_app.app_context():
            generation = texts.generation()
            try:
                if kind == "stats":
                    counts.compute(name, value, generation)
                elif kind == "census":
                    click.echo(f"{counts.update_census()} texts counted")
                elif kind == "spread":
                    asked = {key: items[0] for key, items in parse_qs(value, keep_blank_values=True).items()}
                    texts.spread_now(name, asked.get("scope", ""), asked.get("mode", "token"), asked.get("q", ""))
                else:
                    with current_app.test_request_context("/texts/concordance/count/?" + value):
                        q, _, lemma, tests, query, _ = texts.concordance_ask()
                        texts.count_now(name, indexer.client(), q, query, tests, lemma)
            except Exception as error:
                if kind != "census":
                    tasks.write(name, {"name": name, "generation": generation, "created": time.time(),
                                       "failed": f"{type(error).__name__}: {str(error)[:300]}"})
                raise
    finally:
        tasks.release(name)
        click.echo(f"{kind} done in {round(time.time() - started, 1)} s")


@ingest_group.command("stats")
@click.argument("scope", required=False, default="")
def stats(scope):
    """Count the forms and lemmas of a scope now, all texts when no scope"""
    from . import counts, texts

    started = time.time()
    with current_app.app_context():
        found = counts.compute(counts.stats_name(scope), scope, texts.generation())
    click.echo(f"{found['tokens']} tokens, {found['forms']} forms, {found['lemmas']} lemmas in {found['texts']} texts, "
               f"{round(time.time() - started, 1)} s")


def register(app) -> None:
    app.cli.add_command(ingest_group)
