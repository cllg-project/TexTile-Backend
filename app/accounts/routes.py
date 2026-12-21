import os

from flask import Blueprint, Response, jsonify, request
from sqlalchemy import func, select

from dapytains.app.database import db

from ..ingestion.styles import clean
from . import auth, mail, samples
from .auth import AccountError, can, current_session, current_user, needs, signed_in
from .models import Annotation, Comment, Invite, Item, Sample, Search, Session, Shelf, User, Word, now

blueprint = Blueprint("accounts", __name__, url_prefix="/auth")
KINDS = ("passage", "work", "text", "collection")
STYLES = ("bold", "italic", "underline", "mark", "red", "blue", "green")
MAX_SHELVES = 300
MAX_SAMPLES = 5000
MAX_WORDS = 500
MAX_COMMENTS = 100
MAX_ANNOTATIONS = 500
MAX_TAGS = 20


def site_url() -> str:
    found = os.getenv("PUBLIC_SITE_URL") or request.headers.get("Origin") or request.host_url
    return found.rstrip("/")


def link_for(purpose: str, token: str) -> str:
    return f"{site_url()}/account?{'reset' if purpose == 'reset' else 'invite'}={token}"


def body() -> dict:
    return request.get_json(silent=True) or {}


def text(data: dict, key: str, limit: int = 200) -> str:
    return " ".join(str(data.get(key) or "").split())[:limit]


def send_link(email: str, role: str, purpose: str, by=None) -> dict:
    token = auth.make_invite(email, role, purpose, by)
    link = link_for(purpose, token)
    return {"link": link, "sent": mail.send(email, purpose, link, auth.invite_days())}


@blueprint.get("/settings")
def settings_route():
    return jsonify({"signup": auth.signup_open(), "mail": mail.configured(), "roles": list(auth.ROLES)})


@blueprint.post("/login")
def login_route():
    data = body()
    user = User.query.filter_by(email=(data.get("email") or "").strip().lower()).first()
    if not auth.check_password(user, data.get("password") or "") or not user.active:
        return auth.message("wrong email or password", 401)
    return jsonify({"token": auth.open_session(user), "user": user.json()})


@blueprint.post("/logout")
def logout_route():
    found = current_session()
    if found is not None:
        db.session.delete(found)
        db.session.commit()
    return jsonify({"ok": True})


@blueprint.get("/me")
@signed_in
def me_route():
    return jsonify(current_user().json())


@blueprint.put("/me")
@signed_in
def save_me_route():
    user, data = current_user(), body()
    if "name" in data:
        if not text(data, "name"):
            raise AccountError("the name cannot be empty")
        user.name = text(data, "name")
    for key in ("institution", "orcid"):
        if key in data:
            setattr(user, key, text(data, key) or None)
    if isinstance(data.get("prefs"), dict):
        user.prefs = {**(user.prefs or {}), **data["prefs"]}
    if data.get("password"):
        if not auth.check_password(user, data.get("current") or ""):
            raise AccountError("the current password is not right", 403)
        auth.set_password(user, data["password"])
        Session.query.filter(Session.user_id == user.id, Session.id != current_session().id).delete()
    db.session.commit()
    return jsonify(user.json())


@blueprint.delete("/me")
@signed_in
def delete_me_route():
    user, data = current_user(), body()
    if not auth.check_password(user, data.get("password") or ""):
        raise AccountError("the password is not right", 403)
    if user.role == "admin" and auth.admins() <= 1:
        raise AccountError("this is the last admin, make another admin first")
    remove_user(user)
    return jsonify({"ok": True})


def remove_user(user: User) -> None:
    for model in (Session, Item, Search, Comment, Annotation, Sample, Shelf, Word):
        model.query.filter_by(user_id=user.id).delete()
    Invite.query.filter_by(by_id=user.id).update({"by_id": None})
    db.session.delete(user)
    db.session.commit()


@blueprint.get("/me/export")
@signed_in
def export_route():
    user = current_user()
    return jsonify({"user": user.json(), "items": [item.json() for item in Item.query.filter_by(user_id=user.id)],
                    "searches": [item.json() for item in Search.query.filter_by(user_id=user.id)],
                    "corpora": [item.json() for item in Shelf.query.filter_by(user_id=user.id)],
                    "samples": [item.json() for item in adopt(Sample.query.filter_by(user_id=user.id).all())],
                    "words": [item.json() for item in Word.query.filter_by(user_id=user.id)]})


@blueprint.get("/me/items")
@signed_in
def items_route():
    rows = Item.query.filter_by(user_id=current_user().id).order_by(Item.created.desc())
    return jsonify({"items": [row.json() for row in rows]})


@blueprint.post("/me/items")
@signed_in
def add_item_route():
    user, data = current_user(), body()
    kind, target, ref = text(data, "kind", 20), text(data, "target", 500), text(data, "ref", 100)
    if kind not in KINDS or not target:
        raise AccountError(f"an item needs a kind ({', '.join(KINDS)}) and a target")
    found = Item.query.filter_by(user_id=user.id, kind=kind, target=target, ref=ref or None).first()
    if found is None:
        found = Item(user_id=user.id, kind=kind, target=target, ref=ref or None)
        db.session.add(found)
    if text(data, "label"):
        found.label = text(data, "label", 300)
    if "note" in data:
        found.note = str(data.get("note") or "")[:2000] or None
    db.session.commit()
    return jsonify(found.json())


@blueprint.delete("/me/items/<int:item_id>")
@signed_in
def remove_item_route(item_id):
    Item.query.filter_by(id=item_id, user_id=current_user().id).delete()
    db.session.commit()
    return jsonify({"ok": True})


@blueprint.get("/me/searches")
@signed_in
def searches_route():
    rows = Search.query.filter_by(user_id=current_user().id).order_by(Search.created.desc())
    return jsonify({"searches": [row.json() for row in rows]})


@blueprint.post("/me/searches")
@signed_in
def add_search_route():
    user, data = current_user(), body()
    url = str(data.get("url") or "").strip()[:2000]
    if not url or "://" in url or url.startswith("//"):
        raise AccountError("a search needs the address of its page on this site")
    found = Search.query.filter_by(user_id=user.id, url=url).first() or Search(user_id=user.id, url=url)
    found.label = text(data, "label") or url
    db.session.add(found)
    db.session.commit()
    return jsonify(found.json())


@blueprint.delete("/me/searches/<int:search_id>")
@signed_in
def remove_search_route(search_id):
    Search.query.filter_by(id=search_id, user_id=current_user().id).delete()
    db.session.commit()
    return jsonify({"ok": True})


def shelf_of(corpus_id: int) -> Shelf:
    found = Shelf.query.filter_by(id=corpus_id, user_id=current_user().id).first()
    if found is None:
        raise AccountError("unknown corpus", 404)
    return found


def sample_of(sample_id: int) -> Sample:
    found = Sample.query.filter_by(id=sample_id, user_id=current_user().id).first()
    if found is None:
        raise AccountError("unknown sample", 404)
    return found


def shelf_name(data: dict) -> str:
    name = text(data, "name", 120)
    if not name:
        raise AccountError("the corpus needs a name")
    return name


def listed(row: Sample) -> dict:
    return {**row.json(False), "html": row.html or ""}


def adopt(rows: list) -> list:
    old = [row for row in rows if row.comment]
    for row in old:
        row.comments.append(Comment(user_id=row.user_id, body=row.comment, created=row.created, updated=row.created))
        row.comment = None
    if old:
        db.session.commit()
    return rows


def comment_body(data: dict) -> str:
    found = str(data.get("body") or "").strip()[:5000]
    if not found:
        raise AccountError("the comment cannot be empty")
    return found


def touch(row: Sample) -> None:
    shelf = db.session.get(Shelf, row.corpus_id)
    if shelf is not None:
        shelf.updated = now()


@blueprint.get("/me/corpora")
@signed_in
def corpora_route():
    user = current_user()
    counts = dict(db.session.query(Sample.corpus_id, func.count(Sample.id)).filter(Sample.user_id == user.id).group_by(Sample.corpus_id).all())
    rows = Shelf.query.filter_by(user_id=user.id).order_by(Shelf.updated.desc(), Shelf.id.desc())
    return jsonify({"corpora": [row.json(counts.get(row.id, 0)) for row in rows]})


@blueprint.post("/me/corpora")
@signed_in
def add_corpus_route():
    user, data = current_user(), body()
    if Shelf.query.filter_by(user_id=user.id).count() >= MAX_SHELVES:
        raise AccountError(f"at most {MAX_SHELVES} corpora")
    found = Shelf(user_id=user.id, name=shelf_name(data), note=str(data.get("note") or "")[:2000] or None)
    db.session.add(found)
    db.session.commit()
    return jsonify(found.json())


@blueprint.get("/me/corpora/<int:corpus_id>")
@signed_in
def corpus_route(corpus_id):
    found = shelf_of(corpus_id)
    rows = adopt(Sample.query.filter_by(corpus_id=found.id).order_by(Sample.created.desc(), Sample.id.desc()).all())
    return jsonify({"corpus": found.json(len(rows)), "samples": [listed(row) for row in rows]})


@blueprint.put("/me/corpora/<int:corpus_id>")
@signed_in
def save_corpus_route(corpus_id):
    found, data = shelf_of(corpus_id), body()
    if "name" in data:
        found.name = shelf_name(data)
    if "note" in data:
        found.note = str(data.get("note") or "")[:2000] or None
    found.updated = now()
    db.session.commit()
    return jsonify(found.json(Sample.query.filter_by(corpus_id=found.id).count()))


@blueprint.delete("/me/corpora/<int:corpus_id>")
@signed_in
def remove_corpus_route(corpus_id):
    found = shelf_of(corpus_id)
    for model in (Comment, Annotation):
        model.query.filter(model.sample_id.in_(select(Sample.id).where(Sample.corpus_id == found.id))).delete(synchronize_session=False)
    Sample.query.filter_by(corpus_id=found.id).delete()
    db.session.delete(found)
    db.session.commit()
    return jsonify({"ok": True})


@blueprint.post("/me/corpora/<int:corpus_id>/samples")
@signed_in
def add_sample_route(corpus_id):
    user, found, data = current_user(), shelf_of(corpus_id), body()
    if Sample.query.filter_by(corpus_id=found.id).count() >= MAX_SAMPLES:
        raise AccountError(f"at most {MAX_SAMPLES} samples in a corpus")
    urn, ref = text(data, "text", 500), text(data, "ref", 200)
    start, end = text(data, "start", 200), text(data, "end", 200)
    quote = str(data.get("quote") or "").strip()[:20000]
    if not urn or not quote:
        raise AccountError("a sample needs a text and a quote")
    if ref and (start or end) or bool(start) != bool(end):
        raise AccountError("give a ref, or a start and an end")
    try:
        filled = samples.fill(urn, ref, start, end, quote)
    except samples.SampleError as error:
        raise AccountError(str(error), 404)
    except Exception as error:
        raise AccountError(f"the text cannot be read now: {type(error).__name__}", 503)
    row = Sample(corpus_id=found.id, user_id=user.id, text=urn, ref=ref or (f"{start}-{end}" if start != end else start) or None, quote=quote,
                 html=clean(str(data.get("html") or "")[:200000], samples.HTML_TAGS, samples.HTML_ATTRIBUTES, data=True) or None,
                 origin=text(data, "origin", 20) or None, **filled)
    first, at = str(data.get("comment") or "").strip()[:5000], now()
    if first:
        row.comments.append(Comment(user_id=user.id, body=first, created=at, updated=at))
    found.updated = at
    db.session.add(row)
    db.session.commit()
    return jsonify(listed(row))


@blueprint.get("/me/samples/<int:sample_id>")
@signed_in
def sample_route(sample_id):
    return jsonify(adopt([sample_of(sample_id)])[0].json())


@blueprint.put("/me/samples/<int:sample_id>")
@signed_in
def save_sample_route(sample_id):
    row, data = sample_of(sample_id), body()
    if data.get("corpus"):
        try:
            row.corpus_id = shelf_of(int(data["corpus"])).id
        except (TypeError, ValueError):
            raise AccountError("unknown corpus", 404)
    db.session.commit()
    return jsonify(listed(row))


@blueprint.delete("/me/samples/<int:sample_id>")
@signed_in
def remove_sample_route(sample_id):
    db.session.delete(sample_of(sample_id))
    db.session.commit()
    return jsonify({"ok": True})


def comment_of(sample_id: int, comment_id: int) -> Comment:
    found = Comment.query.filter_by(id=comment_id, sample_id=sample_id, user_id=current_user().id).first()
    if found is None:
        raise AccountError("unknown comment", 404)
    return found


@blueprint.post("/me/samples/<int:sample_id>/comments")
@signed_in
def add_comment_route(sample_id):
    row = adopt([sample_of(sample_id)])[0]
    if len(row.comments) >= MAX_COMMENTS:
        raise AccountError(f"at most {MAX_COMMENTS} comments on a sample")
    at = now()
    found = Comment(sample_id=row.id, user_id=row.user_id, body=comment_body(body()), created=at, updated=at)
    db.session.add(found)
    touch(row)
    db.session.commit()
    return jsonify(found.json())


@blueprint.put("/me/samples/<int:sample_id>/comments/<int:comment_id>")
@signed_in
def save_comment_route(sample_id, comment_id):
    found = comment_of(sample_id, comment_id)
    found.body, found.updated = comment_body(body()), now()
    touch(sample_of(sample_id))
    db.session.commit()
    return jsonify(found.json())


@blueprint.delete("/me/samples/<int:sample_id>/comments/<int:comment_id>")
@signed_in
def remove_comment_route(sample_id, comment_id):
    db.session.delete(comment_of(sample_id, comment_id))
    touch(sample_of(sample_id))
    db.session.commit()
    return jsonify({"ok": True})


def annotation_of(sample_id: int, annotation_id: int) -> Annotation:
    found = Annotation.query.filter_by(id=annotation_id, sample_id=sample_id, user_id=current_user().id).first()
    if found is None:
        raise AccountError("unknown annotation", 404)
    return found


def tags_of(data: dict) -> list:
    found = data.get("tags") or []
    if not isinstance(found, list):
        raise AccountError("the tags must be a list")
    tags = list(dict.fromkeys(" ".join(str(tag).split())[:60] for tag in found if str(tag).strip()))
    if len(tags) > MAX_TAGS:
        raise AccountError(f"at most {MAX_TAGS} tags on an annotation")
    return tags


def fill_annotation(found: Annotation, row: Sample, data: dict) -> None:
    if "start" in data or "end" in data or found.uid is None:
        try:
            start, end = int(data.get("start")), int(data.get("end"))
        except (TypeError, ValueError):
            raise AccountError("an annotation needs a start and an end")
        if not 0 <= start < end <= len(row.quote or ""):
            raise AccountError("the annotation is outside the passage")
        found.start, found.end, found.quote = start, end, row.quote[start:end]
    if "tags" in data:
        found.tags = tags_of(data)
    if "comment" in data:
        found.body = str(data.get("comment") or "").strip()[:5000] or None
    found.updated = now()


@blueprint.get("/me/tags")
@signed_in
def tags_route():
    counts = {}
    for tags, in db.session.query(Annotation.tags).filter(Annotation.user_id == current_user().id):
        for tag in tags or []:
            counts[tag] = counts.get(tag, 0) + 1
    return jsonify({"tags": [{"tag": tag, "n": n} for tag, n in sorted(counts.items(), key=lambda item: (-item[1], item[0].lower()))]})


@blueprint.post("/me/samples/<int:sample_id>/annotations")
@signed_in
def add_annotation_route(sample_id):
    row, data = sample_of(sample_id), body()
    if len(row.annotations) >= MAX_ANNOTATIONS:
        raise AccountError(f"at most {MAX_ANNOTATIONS} annotations on a sample")
    uid = text(data, "uid", 80) or os.urandom(8).hex()
    found = next((item for item in row.annotations if item.uid == uid), None)
    if found is None:
        found = Annotation(sample_id=row.id, user_id=row.user_id, uid=None, created=now())
    fill_annotation(found, row, data)
    found.uid = uid
    if found.id is None:
        row.annotations.append(found)
    touch(row)
    db.session.commit()
    return jsonify(found.json())


@blueprint.put("/me/samples/<int:sample_id>/annotations/<int:annotation_id>")
@signed_in
def save_annotation_route(sample_id, annotation_id):
    found = annotation_of(sample_id, annotation_id)
    row = sample_of(sample_id)
    fill_annotation(found, row, body())
    touch(row)
    db.session.commit()
    return jsonify(found.json())


@blueprint.delete("/me/samples/<int:sample_id>/annotations/<int:annotation_id>")
@signed_in
def remove_annotation_route(sample_id, annotation_id):
    db.session.delete(annotation_of(sample_id, annotation_id))
    touch(sample_of(sample_id))
    db.session.commit()
    return jsonify({"ok": True})


@blueprint.get("/me/corpora/<int:corpus_id>/export")
@signed_in
def export_corpus_route(corpus_id):
    user, found = current_user(), shelf_of(corpus_id)
    kind = request.args.get("format") or "json"
    if kind not in samples.FORMATS:
        raise AccountError(f"the format is one of {', '.join(samples.FORMATS)}")
    rows = adopt(Sample.query.filter_by(corpus_id=found.id).order_by(Sample.created, Sample.id).all())
    important = [row.word for row in Word.query.filter_by(user_id=user.id).order_by(Word.word)]
    name = "".join(char if char.isalnum() or char in "-_" else "_" for char in found.name)[:60] or "corpus"
    return Response(samples.export(found, rows, user, important, kind), mimetype=samples.FORMATS[kind],
                    headers={"Content-Disposition": f'attachment; filename="{name}{samples.FILES.get(kind, "." + kind)}"'})


@blueprint.get("/me/words")
@signed_in
def words_route():
    rows = Word.query.filter_by(user_id=current_user().id).order_by(Word.word)
    return jsonify({"words": [row.json() for row in rows], "styles": list(STYLES)})


def word_style(data: dict, default: str = "bold") -> str:
    style = text(data, "style", 20) or default
    if style not in STYLES:
        raise AccountError(f"the style is one of {', '.join(STYLES)}")
    return style


@blueprint.post("/me/words")
@signed_in
def add_word_route():
    user, data = current_user(), body()
    word = text(data, "word", 80)
    if not word:
        raise AccountError("the word cannot be empty")
    found = next((row for row in Word.query.filter_by(user_id=user.id) if row.word.lower() == word.lower()), None)
    if found is None:
        if Word.query.filter_by(user_id=user.id).count() >= MAX_WORDS:
            raise AccountError(f"at most {MAX_WORDS} words")
        found = Word(user_id=user.id, word=word)
        db.session.add(found)
    found.style = word_style(data, found.style or "bold")
    db.session.commit()
    return jsonify(found.json())


@blueprint.put("/me/words/<int:word_id>")
@signed_in
def save_word_route(word_id):
    found, data = Word.query.filter_by(id=word_id, user_id=current_user().id).first(), body()
    if found is None:
        raise AccountError("unknown word", 404)
    if text(data, "word", 80):
        found.word = text(data, "word", 80)
    found.style = word_style(data, found.style)
    db.session.commit()
    return jsonify(found.json())


@blueprint.delete("/me/words/<int:word_id>")
@signed_in
def remove_word_route(word_id):
    Word.query.filter_by(id=word_id, user_id=current_user().id).delete()
    db.session.commit()
    return jsonify({"ok": True})


@blueprint.post("/forgot")
def forgot_route():
    try:
        email = auth.clean_email(body().get("email"))
    except AccountError:
        return jsonify({"ok": True})
    user = User.query.filter_by(email=email, active=True).first()
    if user is not None:
        send_link(email, user.role, "reset")
    return jsonify({"ok": True, "mail": mail.configured()})


@blueprint.post("/signup")
def signup_route():
    if not auth.signup_open():
        return auth.message("accounts are made by invitation", 403)
    try:
        email = auth.clean_email(body().get("email"))
    except AccountError as error:
        return auth.message(str(error), 400)
    user = User.query.filter_by(email=email).first()
    if user is not None:
        send_link(email, user.role, "reset")
    else:
        send_link(email, "user", "signup")
    return jsonify({"ok": True, "mail": mail.configured()})


@blueprint.get("/invite/<token>")
def invite_route(token):
    try:
        found = auth.find_invite(token)
    except AccountError as error:
        return auth.message(str(error), error.code)
    user = User.query.filter_by(email=found.email).first()
    return jsonify({"email": found.email, "purpose": found.purpose, "role": found.role, "name": user.name if user else ""})


@blueprint.post("/accept")
def accept_route():
    data = body()
    try:
        found = auth.find_invite(data.get("token"))
        user = User.query.filter_by(email=found.email).first()
        if found.purpose == "reset":
            if user is None:
                raise AccountError("this account does not exist any more", 404)
        elif user is not None:
            raise AccountError("this email already has an account, sign in or ask for a new password")
        else:
            if not text(data, "name"):
                raise AccountError("the name cannot be empty")
            user = User(email=found.email, name=text(data, "name"), role=found.role)
            db.session.add(user)
        auth.set_password(user, data.get("password") or "")
        found.used = now()
        db.session.flush()
        if found.purpose == "reset":
            Session.query.filter_by(user_id=user.id).delete()
        db.session.commit()
    except AccountError as error:
        db.session.rollback()
        return auth.message(str(error), error.code)
    return jsonify({"token": auth.open_session(user), "user": user.json()})


@blueprint.get("/users")
@needs("accounts")
def users_route():
    q = (request.args.get("q") or "").strip().lower()
    rows = User.query.order_by(User.name)
    users = [row.json() for row in rows if not q or q in row.email or q in (row.name or "").lower()]
    return jsonify({"users": users})


def target(user_id: int) -> User:
    found = db.session.get(User, user_id)
    if found is None:
        raise AccountError("unknown account", 404)
    return found


@blueprint.put("/users/<int:user_id>")
@needs("accounts")
def save_user_route(user_id):
    actor, user, data = current_user(), target(user_id), body()
    role = data.get("role") if data.get("role") not in (None, "") else None
    active = bool(data["active"]) if "active" in data else None
    auth.check_change(actor, user, role=role, active=active)
    if role is not None:
        user.role = role
    if active is not None:
        user.active = active
        if not active:
            Session.query.filter_by(user_id=user.id).delete()
    if text(data, "name"):
        user.name = text(data, "name")
    db.session.commit()
    return jsonify(user.json())


@blueprint.delete("/users/<int:user_id>")
@needs("accounts")
def remove_user_route(user_id):
    actor, user = current_user(), target(user_id)
    auth.check_change(actor, user, removing=True)
    remove_user(user)
    return jsonify({"ok": True})


@blueprint.post("/users/<int:user_id>/reset")
@needs("accounts")
def reset_user_route(user_id):
    actor, user = current_user(), target(user_id)
    auth.check_change(actor, user)
    return jsonify(send_link(user.email, user.role, "reset", actor))


@blueprint.get("/invites")
@needs("accounts")
def invites_route():
    rows = Invite.query.filter(Invite.used.is_(None), Invite.expires > now(), Invite.purpose == "invite").order_by(Invite.created.desc())
    return jsonify({"invites": [row.json() for row in rows]})


@blueprint.post("/invites")
@needs("accounts")
def invite_user_route():
    actor, data = current_user(), body()
    email, role = auth.clean_email(data.get("email")), data.get("role") or "user"
    if role == "admin" and actor.role != "admin":
        raise AccountError("only an admin can make someone admin", 403)
    if User.query.filter_by(email=email).first() is not None:
        raise AccountError("this email already has an account")
    return jsonify({"email": email, "role": role, **send_link(email, role, "invite", actor)})


@blueprint.delete("/invites/<int:invite_id>")
@needs("accounts")
def remove_invite_route(invite_id):
    Invite.query.filter_by(id=invite_id).delete()
    db.session.commit()
    return jsonify({"ok": True})
