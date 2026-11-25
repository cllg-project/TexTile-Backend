import os

from flask import Blueprint, jsonify, request

from dapytains.app.database import db

from . import auth, mail
from .auth import AccountError, can, current_session, current_user, needs, signed_in
from .models import Invite, Item, Search, Session, User, now

blueprint = Blueprint("accounts", __name__, url_prefix="/auth")
KINDS = ("passage", "work", "text", "collection")


def site_url() -> str:
    found = os.getenv("PUBLIC_SITE_URL") or request.headers.get("Origin") or request.host_url
    return found.rstrip("/")


def link_for(purpose: str, token: str) -> str:
    return f"{site_url()}/account.html?{'reset' if purpose == 'reset' else 'invite'}={token}"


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
    for model in (Session, Item, Search):
        model.query.filter_by(user_id=user.id).delete()
    Invite.query.filter_by(by_id=user.id).update({"by_id": None})
    db.session.delete(user)
    db.session.commit()


@blueprint.get("/me/export")
@signed_in
def export_route():
    user = current_user()
    return jsonify({"user": user.json(), "items": [item.json() for item in Item.query.filter_by(user_id=user.id)],
                    "searches": [item.json() for item in Search.query.filter_by(user_id=user.id)]})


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
