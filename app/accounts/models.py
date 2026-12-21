from datetime import datetime, timezone

from dapytains.app.database import db, JSONEncoded


class JSON(JSONEncoded):
    cache_ok = True


def now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def stamp(value):
    return value.isoformat() if value else None


class User(db.Model):
    __tablename__ = "account_user"

    id = db.Column(db.Integer, primary_key=True)
    email = db.Column(db.String, nullable=False, unique=True, index=True)
    name = db.Column(db.String, nullable=False, default="")
    password = db.Column(db.String)
    role = db.Column(db.String, nullable=False, default="user")
    active = db.Column(db.Boolean, nullable=False, default=True)
    institution = db.Column(db.String)
    orcid = db.Column(db.String)
    prefs = db.Column(JSON)
    created = db.Column(db.DateTime, default=now)
    seen = db.Column(db.DateTime)

    def json(self) -> dict:
        from .auth import allowed

        return {
            "id": self.id, "email": self.email, "name": self.name, "role": self.role, "active": self.active,
            "institution": self.institution or "", "orcid": self.orcid or "", "prefs": self.prefs or {},
            "created": stamp(self.created), "seen": stamp(self.seen), "can": allowed(self),
        }


class Session(db.Model):
    __tablename__ = "account_session"

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("account_user.id"), nullable=False, index=True)
    token = db.Column(db.String, nullable=False, unique=True)
    agent = db.Column(db.String)
    created = db.Column(db.DateTime, default=now)
    expires = db.Column(db.DateTime, nullable=False)
    seen = db.Column(db.DateTime, default=now)


class Invite(db.Model):
    __tablename__ = "account_invite"

    id = db.Column(db.Integer, primary_key=True)
    email = db.Column(db.String, nullable=False, index=True)
    role = db.Column(db.String, nullable=False, default="user")
    purpose = db.Column(db.String, nullable=False, default="invite")
    token = db.Column(db.String, nullable=False, unique=True)
    by_id = db.Column(db.Integer, db.ForeignKey("account_user.id"))
    created = db.Column(db.DateTime, default=now)
    expires = db.Column(db.DateTime, nullable=False)
    used = db.Column(db.DateTime)

    def json(self) -> dict:
        return {"id": self.id, "email": self.email, "role": self.role, "purpose": self.purpose,
                "created": stamp(self.created), "expires": stamp(self.expires), "used": stamp(self.used)}


class Item(db.Model):
    __tablename__ = "account_item"

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("account_user.id"), nullable=False, index=True)
    kind = db.Column(db.String, nullable=False)
    target = db.Column(db.String, nullable=False)
    ref = db.Column(db.String)
    label = db.Column(db.String)
    note = db.Column(db.Text)
    created = db.Column(db.DateTime, default=now)

    def json(self) -> dict:
        return {"id": self.id, "kind": self.kind, "target": self.target, "ref": self.ref or "", "label": self.label or "",
                "note": self.note or "", "created": stamp(self.created)}


class Search(db.Model):
    __tablename__ = "account_search"

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("account_user.id"), nullable=False, index=True)
    label = db.Column(db.String, nullable=False, default="")
    url = db.Column(db.String, nullable=False)
    created = db.Column(db.DateTime, default=now)

    def json(self) -> dict:
        return {"id": self.id, "label": self.label, "url": self.url, "created": stamp(self.created)}


class Shelf(db.Model):
    __tablename__ = "account_corpus"

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("account_user.id"), nullable=False, index=True)
    name = db.Column(db.String, nullable=False)
    note = db.Column(db.Text)
    created = db.Column(db.DateTime, default=now)
    updated = db.Column(db.DateTime, default=now)

    def json(self, count: int = 0) -> dict:
        return {"id": self.id, "name": self.name, "note": self.note or "", "created": stamp(self.created),
                "updated": stamp(self.updated), "samples": count}


class Sample(db.Model):
    __tablename__ = "account_sample"

    id = db.Column(db.Integer, primary_key=True)
    corpus_id = db.Column(db.Integer, db.ForeignKey("account_corpus.id"), nullable=False, index=True)
    user_id = db.Column(db.Integer, db.ForeignKey("account_user.id"), nullable=False, index=True)
    text = db.Column(db.String, nullable=False)
    ref = db.Column(db.String)
    quote = db.Column(db.Text, nullable=False, default="")
    html = db.Column(db.Text)
    xml = db.Column(db.Text)
    tokens = db.Column(JSON)
    meta = db.Column(JSON)
    comment = db.Column(db.Text)
    origin = db.Column(db.String)
    created = db.Column(db.DateTime, default=now)
    comments = db.relationship("Comment", order_by="Comment.id", lazy="selectin", cascade="all, delete-orphan")
    annotations = db.relationship("Annotation", order_by="Annotation.start", lazy="selectin", cascade="all, delete-orphan")

    def json(self, full: bool = True) -> dict:
        out = {"id": self.id, "corpus": self.corpus_id, "text": self.text, "ref": self.ref or "", "quote": self.quote or "",
               "comments": [item.json() for item in self.comments], "annotations": [item.json() for item in self.annotations],
               "origin": self.origin or "", "meta": self.meta or {},
               "created": stamp(self.created), "tokens": len(self.tokens or [])}
        if full:
            out.update({"html": self.html or "", "xml": self.xml or "", "tokens": self.tokens or []})
        return out


class Comment(db.Model):
    __tablename__ = "account_comment"

    id = db.Column(db.Integer, primary_key=True)
    sample_id = db.Column(db.Integer, db.ForeignKey("account_sample.id"), nullable=False, index=True)
    user_id = db.Column(db.Integer, db.ForeignKey("account_user.id"), nullable=False, index=True)
    body = db.Column(db.Text, nullable=False, default="")
    created = db.Column(db.DateTime, default=now)
    updated = db.Column(db.DateTime, default=now)

    def json(self) -> dict:
        return {"id": self.id, "body": self.body, "created": stamp(self.created), "updated": stamp(self.updated)}


class Annotation(db.Model):
    __tablename__ = "account_annotation"

    id = db.Column(db.Integer, primary_key=True)
    sample_id = db.Column(db.Integer, db.ForeignKey("account_sample.id"), nullable=False, index=True)
    user_id = db.Column(db.Integer, db.ForeignKey("account_user.id"), nullable=False, index=True)
    uid = db.Column(db.String, nullable=False)
    start = db.Column(db.Integer, nullable=False)
    end = db.Column(db.Integer, nullable=False)
    quote = db.Column(db.Text, nullable=False, default="")
    tags = db.Column(JSON)
    body = db.Column(db.Text)
    created = db.Column(db.DateTime, default=now)
    updated = db.Column(db.DateTime, default=now)

    def json(self) -> dict:
        return {"id": self.id, "uid": self.uid, "start": self.start, "end": self.end, "quote": self.quote, "tags": self.tags or [],
                "comment": self.body or "", "created": stamp(self.created), "updated": stamp(self.updated)}


class Word(db.Model):
    __tablename__ = "account_word"

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("account_user.id"), nullable=False, index=True)
    word = db.Column(db.String, nullable=False)
    style = db.Column(db.String, nullable=False, default="bold")
    created = db.Column(db.DateTime, default=now)

    def json(self) -> dict:
        return {"id": self.id, "word": self.word, "style": self.style, "created": stamp(self.created)}
