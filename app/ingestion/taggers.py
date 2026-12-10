import hashlib
import json
import os
import re
import shutil
import tarfile
from collections import Counter
from typing import Dict, Iterable, List, Optional, Tuple

from dapytains.app.database import db

from . import config
from .manifest import combine
from .models import Corpus, LemmaDefault, LemmaModel, TaggerRun, Text, now

LATIN = "biblissima-textes/papie-latin"
FRENCH = "biblissima-textes/papie-french"
GREEK = "biblissima-textes/papie-greek"
IKELOS = "biblissima-textes/pie-thunder-greek"
LEGACY = "biblissima-textes/papie-legacy"
HUB = {
    LATIN: "c7c40de8c3bea5dac046a0cbf7b211515b976511",
    FRENCH: "8904f32d8a69f451a9137f1a278f98197b1e9603",
    GREEK: "1d6b4bb539a779644164607b1b2496602eae1f84",
    IKELOS: "e71d8dec1df12dcbe894051c861bcfc53adbf48d",
    LEGACY: "b9bbd3836a9ef49cb1d587ec026926969f5526ed",
}
BUILTIN = {
    "grc": ("grc", "Ancient Greek", GREEK),
    "grc_ikelos": ("grc", "Ancient Greek, Ikelos", IKELOS),
    "lasla": ("lat", "Latin, LASLA", LATIN),
    "fro": ("fro", "Old French", FRENCH),
    "frm": ("frm", "Middle French", FRENCH),
    "freem": ("fr", "Early modern French", LEGACY),
    "dum": ("dum", "Middle Dutch, lemma only", LEGACY),
    "occ_cont": ("oci", "Contemporary Occitan", LEGACY),
    "osp": ("osp", "Old Castilian", LEGACY),
    "grc_grecy": ("grc", "Ancient Greek, GreCy", None),
    "grc_soter": ("grc", "Ancient Greek, Soter and GreCy", None),
    "hy_hye": ("hye", "Eastern Armenian", LEGACY),
    "hy_hyw": ("hyw", "Western Armenian", LEGACY),
    "hy_xcl": ("xcl", "Classical Armenian", LEGACY),
}
ENGINES = {"grc_grecy", "grc_soter"}
NAME = re.compile(r"^[a-z0-9][a-z0-9_-]{1,40}$")
LANG = re.compile(r"^[a-z]{2,8}$")
PIPELINE = r"[a-z]{2,4}_[a-z0-9_]{2,40}"
REPO = r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+"
ENGINE = rf"(?:soter:{REPO}(?:#[a-z]+)?|papie:{REPO}(?:#[A-Za-z0-9_.-]+(?:/\*)?)?(?:@[0-9a-f]{{7,40}})?|{PIPELINE})"
TASK = r"[A-Za-z][A-Za-z0-9_\[\]]{0,30}"
PATH = re.compile(rf"^(?:{PIPELINE}|(?:<{ENGINE}(?:,{TASK})+>)+)$")


class ModelError(Exception):
    pass


def catalogue() -> List[dict]:
    found = [{"name": name, "lang": lang, "kind": "builtin", "label": label, "version": HUB[repo][:7] if repo else ""}
             for name, (lang, label, repo) in BUILTIN.items()]
    return found + [row.json() for row in LemmaModel.query.order_by(LemmaModel.name)]


def chosen() -> Dict[str, str]:
    found = dict(config.lemma_models())
    found.update({row.lang: row.model for row in LemmaDefault.query})
    return found


def models_for(corpus: Optional[Corpus]) -> Dict[str, str]:
    return {**chosen(), **((corpus.models or {}) if corpus is not None else {})}


def key_of(name: Optional[str], uploaded: Optional[Dict[str, LemmaModel]] = None, legacy: bool = False) -> Optional[str]:
    if not name:
        return None
    if name in BUILTIN:
        repo = BUILTIN[name][2]
        return f"{name}@{HUB[repo][:7]}" if repo and not legacy else name
    row = (uploaded or {}).get(name) if uploaded is not None else LemmaModel.query.filter_by(name=name).first()
    return f"custom-{row.name}-{row.sha[:8]}" if row is not None else None


def keys_for(corpus: Optional[Corpus], legacy: bool = False) -> Dict[str, str]:
    uploaded = {row.name: row for row in LemmaModel.query}
    keys = {lang: key_of(name, uploaded, legacy) for lang, name in models_for(corpus).items()}
    return {lang: key for lang, key in keys.items() if key}


def keys_by_corpus(corpora: Dict[int, Corpus], legacy: bool = False) -> Dict[int, Dict[str, str]]:
    return {key: keys_for(corpus, legacy) for key, corpus in corpora.items()}


def stamp(derived: Optional[str], keys: Dict[str, str]) -> Optional[str]:
    return combine(derived, json.dumps(keys, sort_keys=True)) if derived else None


def text_keys(row: Text, current: Dict[str, str], old: Dict[str, str]) -> Dict[str, str]:
    if row.models is not None:
        return row.models
    return old if row.lemmas else current


def langs_of(row: Text) -> set:
    return set(row.models or {}) | ({row.lang} if row.lang else set())


def behind(row: Text, have: Dict[str, str], current: Dict[str, str]) -> List[str]:
    return sorted(lang for lang in langs_of(row) if current.get(lang) and have.get(lang) != current[lang])


def describe(key: Optional[str]) -> Optional[dict]:
    if not key:
        return None
    if key.startswith("custom-"):
        name, _, version = key[len("custom-"):].rpartition("-")
    else:
        name, _, version = key.partition("@")
    return {"key": key, "model": name, "version": version, "current": key_of(name) == key}


def specs(keys: Iterable[str]) -> Dict[str, dict]:
    keys = set(keys)
    out = {}
    for name, (_, _, repo) in BUILTIN.items():
        key = key_of(name)
        if repo and key in keys:
            out[key] = {"base": name, "revisions": {repo: HUB[repo]}}
    for row in LemmaModel.query:
        key = f"custom-{row.name}-{row.sha[:8]}"
        if key in keys:
            folder = config.path("models", row.name, row.sha[:8])
            out[key] = {"base": row.base, "path": row.path or "",
                        "files": [{"path": os.path.join(folder, item["file"]), "tasks": item.get("tasks") or []} for item in row.files]}
    return out


def clean_tasks(value) -> List[str]:
    items = value if isinstance(value, list) else str(value or "").replace(";", ",").split(",")
    return [item.strip() for item in items if item and item.strip()]


def save_engines(name: str, lang: str, base: str, path: str, note: str) -> LemmaModel:
    if not PATH.match(path):
        raise ModelError("engines look like <papie:org/repo#variant@commit,lemma,pos>, grc_proiel_sm "
                         "or <soter:Zual/soter-mini,lemma><grc_proiel_sm,pos>")
    if not path.startswith("<") and base not in ENGINES:
        raise ModelError(f"a spacy pipeline alone goes with {' or '.join(sorted(ENGINES))}, give the tasks like <grc_proiel_sm,pos>")
    row = LemmaModel.query.filter_by(name=name).first() or LemmaModel(name=name)
    row.lang, row.base, row.files, row.path, row.note = lang, base, [], path, (note or "").strip() or None
    row.sha = hashlib.sha256(f"{base}\n{path}".encode("utf-8")).hexdigest()
    db.session.add(row)
    db.session.commit()
    shutil.rmtree(config.path("models", name), ignore_errors=True)
    return row


def save(name: str, lang: str, base: str, files: List[Tuple[str, object, List[str]]], note: str = "", path: str = "") -> LemmaModel:
    name, lang, path = (name or "").strip().lower(), (lang or "").strip().lower(), (path or "").strip()
    if not NAME.match(name) or name in BUILTIN:
        raise ModelError("the name takes 2 to 41 small letters, digits, - and _, and not the name of a built in model")
    if not LANG.match(lang):
        raise ModelError("the language is a code like lat, grc or fro")
    if base not in BUILTIN:
        raise ModelError(f"the base must be one of {', '.join(BUILTIN)}")
    if path and files:
        raise ModelError("send model files or engines, not both")
    if path:
        return save_engines(name, lang, base, path, note)
    if not files:
        raise ModelError("send at least one model file")
    staging = config.path("models", name, "upload")
    shutil.rmtree(staging, ignore_errors=True)
    os.makedirs(staging)
    digest, kept = hashlib.sha256(), []
    try:
        for filename, stream, tasks in files:
            filename = os.path.basename(filename or "")
            if not filename.endswith(".tar"):
                raise ModelError(f"{filename or 'a file'} is not a pie model, those end with .tar")
            target = os.path.join(staging, filename)
            with open(target, "wb") as out:
                while chunk := stream.read(1024 * 1024):
                    digest.update(chunk)
                    out.write(chunk)
            if not tarfile.is_tarfile(target):
                raise ModelError(f"{filename} cannot be read as a pie model")
            kept.append({"file": filename, "tasks": tasks})
            digest.update(json.dumps(tasks).encode("utf-8"))
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    sha = digest.hexdigest()
    final = config.path("models", name, sha[:8])
    row = LemmaModel.query.filter_by(name=name).first() or LemmaModel(name=name)
    old = row.sha[:8] if row.sha else None
    shutil.rmtree(final, ignore_errors=True)
    os.replace(staging, final)
    row.lang, row.base, row.files, row.sha, row.note, row.path = lang, base, kept, sha, (note or "").strip() or None, None
    db.session.add(row)
    db.session.commit()
    if old and old != sha[:8]:
        shutil.rmtree(config.path("models", name, old), ignore_errors=True)
    return row


def remove(name: str) -> None:
    row = LemmaModel.query.filter_by(name=name).first()
    if row is None:
        raise ModelError(f"unknown model: {name}")
    LemmaDefault.query.filter_by(model=name).delete()
    for corpus in Corpus.query:
        if name in (corpus.models or {}).values():
            corpus.models = {lang: model for lang, model in corpus.models.items() if model != name}
    db.session.delete(row)
    db.session.commit()
    shutil.rmtree(config.path("models", name), ignore_errors=True)


def known(name: str) -> bool:
    return name in BUILTIN or LemmaModel.query.filter_by(name=name).first() is not None


def set_defaults(choices: Dict[str, Optional[str]]) -> Dict[str, str]:
    for lang, name in choices.items():
        lang = (lang or "").strip().lower()
        if not LANG.match(lang):
            raise ModelError(f"not a language code: {lang}")
        LemmaDefault.query.filter_by(lang=lang).delete()
        if name:
            if not known(name):
                raise ModelError(f"unknown model: {name}")
            db.session.add(LemmaDefault(lang=lang, model=name))
    db.session.commit()
    return chosen()


def clean_models(value) -> Dict[str, str]:
    out = {}
    for lang, name in (value or {}).items():
        lang, name = str(lang).strip().lower(), str(name or "").strip()
        if not name:
            continue
        if not LANG.match(lang):
            raise ModelError(f"not a language code: {lang}")
        if not known(name):
            raise ModelError(f"unknown model: {name}")
        out[lang] = name
    return out


def remember(sig: str, model: str, about: dict) -> None:
    row = db.session.get(TaggerRun, sig)
    if row is None:
        row = TaggerRun(sig=sig, model=model, about=about)
        db.session.add(row)
    row.used = now()
    db.session.commit()


def runs(sigs: Optional[Iterable[str]] = None) -> List[dict]:
    if sigs is None:
        return [row.json() for row in TaggerRun.query.order_by(TaggerRun.used.desc())]
    found = {row.sig: row for row in TaggerRun.query.filter(TaggerRun.sig.in_(list(sigs)))}
    return [found[sig].json() for sig in sigs if sig in found]


def outdated(corpus: Optional[Corpus] = None, rows: Optional[list] = None) -> List[dict]:
    corpora = [corpus] if corpus is not None else Corpus.query.order_by(Corpus.rank, Corpus.id).all()
    found = []
    for item in corpora:
        current, old, kept = keys_for(item), keys_for(item, legacy=True), item.kept or {}
        counts: Dict[str, Counter] = {}
        given = rows if rows is not None and corpus is not None else db.session.query(
            Text.state, Text.derived, Text.lemmas, Text.models, Text.lang).filter(
            Text.corpus_id == item.id, Text.state.isnot(None), Text.derived.isnot(None), Text.lemmas.isnot(None))
        for row in given:
            if row.state is None or row.derived is None or row.lemmas is None:
                continue
            have = text_keys(row, current, old)
            if row.lemmas != stamp(row.derived, have):
                continue
            for lang in behind(row, have, current):
                counts.setdefault(lang, Counter())[have.get(lang)] += 1
        for lang, by in sorted(counts.items()):
            found.append({"corpus": item.name, "lang": lang, "texts": sum(by.values()), "chosen": describe(current[lang]),
                          "from": [{**(describe(key) or {"key": None}), "texts": count} for key, count in by.most_common()],
                          "kept": kept.get(lang) == current[lang]})
    return found


def waiting(corpus: Optional[Corpus] = None, rows: Optional[list] = None) -> int:
    return sum(item["texts"] for item in outdated(corpus, rows) if not item["kept"])


def keep(corpus: Corpus, langs: Optional[Iterable[str]] = None) -> Dict[str, str]:
    current = keys_for(corpus)
    wanted = set(langs) if langs else {item["lang"] for item in outdated(corpus)}
    kept = dict(corpus.kept or {})
    kept.update({lang: current[lang] for lang in wanted if lang in current})
    corpus.kept = kept
    db.session.commit()
    return kept


def use(corpus: Corpus, choices: Dict[str, Optional[str]]) -> Dict[str, str]:
    models = dict(corpus.models or {})
    for lang, name in choices.items():
        lang = str(lang).strip().lower()
        if not LANG.match(lang):
            raise ModelError(f"not a language code: {lang}")
        models.pop(lang, None)
        if name:
            if not known(name):
                raise ModelError(f"unknown model: {name}")
            models[lang] = name
    corpus.models = models
    db.session.commit()
    return models
