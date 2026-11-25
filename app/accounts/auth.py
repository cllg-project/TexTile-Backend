import hashlib
import hmac
import os
import secrets
from datetime import timedelta
from functools import wraps
from typing import List, Optional

from flask import jsonify, request
from werkzeug.security import check_password_hash, generate_password_hash

from dapytains.app.database import db

from .models import Invite, Session, User, now

ROLES = ("admin", "librarian", "user")
PERMISSIONS = {
    "corpus": ("admin", "librarian"),
    "accounts": ("admin", "librarian"),
}
MIN_PASSWORD = 10


class AccountError(Exception):
    def __init__(self, message: str, code: int = 400):
        super().__init__(message)
        self.code = code


def session_days() -> int:
    return max(1, int(os.getenv("ACCOUNT_SESSION_DAYS", "30")))


def invite_days() -> int:
    return max(1, int(os.getenv("ACCOUNT_INVITE_DAYS", "7")))


def signup_open() -> bool:
    return os.getenv("ACCOUNT_SIGNUP", "").lower() in ("1", "true", "yes", "on")


def digest(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def can(user: Optional[User], permission: str) -> bool:
    return user is not None and user.active and user.role in PERMISSIONS.get(permission, ())


def allowed(user: Optional[User]) -> List[str]:
    return sorted(name for name in PERMISSIONS if can(user, name))


def clean_email(value: str) -> str:
    email = (value or "").strip().lower()
    if "@" not in email or email.startswith("@") or email.endswith("@") or " " in email or len(email) > 254:
        raise AccountError("this email address does not look right")
    return email


def set_password(user: User, password: str) -> None:
    if len(password or "") < MIN_PASSWORD:
        raise AccountError(f"the password needs at least {MIN_PASSWORD} characters")
    user.password = generate_password_hash(password)


def check_password(user: Optional[User], password: str) -> bool:
    if user is None or not user.password:
        check_password_hash(generate_password_hash("x"), password or "")
        return False
    return check_password_hash(user.password, password or "")


def open_session(user: User) -> str:
    token = secrets.token_urlsafe(32)
    db.session.add(Session(user_id=user.id, token=digest(token), expires=now() + timedelta(days=session_days()),
                           agent=(request.headers.get("User-Agent") or "")[:200] if request else None))
    user.seen = now()
    db.session.commit()
    return token


def bearer() -> str:
    header = request.headers.get("Authorization", "")
    return header[7:].strip() if header.startswith("Bearer ") else ""


def current_session() -> Optional[Session]:
    token = bearer()
    if not token:
        return None
    found = Session.query.filter_by(token=digest(token)).first()
    if found is None or found.expires < now():
        return None
    return found


def current_user() -> Optional[User]:
    if "account.user" in request.environ:
        return request.environ["account.user"]
    found, user = current_session(), None
    if found is not None:
        user = db.session.get(User, found.user_id)
        if user is not None and not user.active:
            user = None
        if user is not None and (found.seen is None or now() - found.seen > timedelta(minutes=5)):
            found.seen = user.seen = now()
            db.session.commit()
    request.environ["account.user"] = user
    return user


def message(text: str, code: int):
    return jsonify({"message": text}), code


def signed_in(view):
    @wraps(view)
    def wrapper(*args, **kwargs):
        if current_user() is None:
            return message("sign in first", 401)
        try:
            return view(*args, **kwargs)
        except AccountError as error:
            db.session.rollback()
            return message(str(error), error.code)
    return wrapper


def needs(permission: str):
    def decorator(view):
        @wraps(view)
        def wrapper(*args, **kwargs):
            user = current_user()
            if user is None:
                return message("sign in first", 401)
            if not can(user, permission):
                return message("your account cannot do this", 403)
            try:
                return view(*args, **kwargs)
            except AccountError as error:
                db.session.rollback()
                return message(str(error), error.code)
        return wrapper
    return decorator


def same(a: str, b: str) -> bool:
    return hmac.compare_digest(a.encode("utf-8"), b.encode("utf-8"))


def make_invite(email: str, role: str, purpose: str, by: Optional[User] = None) -> str:
    if role not in ROLES:
        raise AccountError(f"the role must be one of {', '.join(ROLES)}")
    token = secrets.token_urlsafe(32)
    Invite.query.filter(Invite.email == email, Invite.purpose == purpose, Invite.used.is_(None)).delete()
    db.session.add(Invite(email=email, role=role, purpose=purpose, token=digest(token), by_id=by.id if by else None,
                          expires=now() + timedelta(days=invite_days())))
    db.session.commit()
    return token


def find_invite(token: str) -> Invite:
    found = Invite.query.filter_by(token=digest(token or "")).first()
    if found is None or found.used is not None or found.expires < now():
        raise AccountError("this link is not valid any more, ask for a new one", 404)
    return found


def admins() -> int:
    return User.query.filter_by(role="admin", active=True).count()


def check_change(actor: User, target: User, role: Optional[str] = None, active: Optional[bool] = None,
                 removing: bool = False) -> None:
    if role is not None and role not in ROLES:
        raise AccountError(f"the role must be one of {', '.join(ROLES)}")
    if actor.role != "admin" and (target.role == "admin" or role == "admin"):
        raise AccountError("only an admin can change an admin account or make someone admin", 403)
    if target.id == actor.id and (removing or active is False or (role is not None and role != target.role)):
        raise AccountError("you cannot change your own role or close your own account here")
    losing = removing or active is False or (role is not None and role != "admin")
    if target.role == "admin" and target.active and losing and admins() <= 1:
        raise AccountError("this is the last admin, make another admin first")
