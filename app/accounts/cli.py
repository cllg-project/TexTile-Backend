import click
from flask import current_app

from dapytains.app.database import db

from . import auth, mail
from .models import User


@click.group("accounts")
def accounts_group():
    """Manage the accounts"""
    return


def fail(error: Exception):
    raise click.ClickException(str(error))


@accounts_group.command("invite")
@click.argument("email")
@click.option("--role", default="user", type=click.Choice(auth.ROLES), help="Role of the new account")
@click.option("--site", default=None, help="Address of the site for the link, PUBLIC_SITE_URL by default")
def invite(email, role, site):
    """Make an invitation link, and send it if mail is set up"""
    import os

    with current_app.app_context():
        db.create_all()
        try:
            email = auth.clean_email(email)
            if User.query.filter_by(email=email).first() is not None:
                raise auth.AccountError("this email already has an account")
            token = auth.make_invite(email, role, "invite")
        except auth.AccountError as error:
            fail(error)
        base = (site or os.getenv("PUBLIC_SITE_URL") or "http://localhost:8000").rstrip("/")
        link = f"{base}/account.html?invite={token}"
        sent = mail.send(email, "invite", link, auth.invite_days())
        click.echo(link)
        click.echo("sent by mail" if sent else "not sent, mail is not set up: give the link yourself")


@accounts_group.command("create")
@click.argument("email")
@click.option("--name", required=True, help="Name shown on the site")
@click.option("--role", default="user", type=click.Choice(auth.ROLES), help="Role of the account")
@click.password_option(help="Password, asked if not given")
def create(email, name, role, password):
    """Make an account with a password"""
    with current_app.app_context():
        db.create_all()
        try:
            email = auth.clean_email(email)
            if User.query.filter_by(email=email).first() is not None:
                raise auth.AccountError("this email already has an account")
            user = User(email=email, name=name.strip(), role=role)
            auth.set_password(user, password)
        except auth.AccountError as error:
            fail(error)
        db.session.add(user)
        db.session.commit()
        click.echo(f"account {email} made with the role {role}")


@accounts_group.command("list")
def list_users():
    """List the accounts"""
    with current_app.app_context():
        for user in User.query.order_by(User.role, User.email):
            state = "" if user.active else " closed"
            click.echo(f"{user.email} {user.role}{state} {user.name}")


@accounts_group.command("role")
@click.argument("email")
@click.argument("role", type=click.Choice(auth.ROLES))
def set_role(email, role):
    """Change the role of an account"""
    with current_app.app_context():
        user = User.query.filter_by(email=email.strip().lower()).first()
        if user is None:
            fail(ValueError("unknown account"))
        if user.role == "admin" and role != "admin" and auth.admins() <= 1:
            fail(ValueError("this is the last admin, make another admin first"))
        user.role = role
        db.session.commit()
        click.echo(f"{user.email} is now {role}")


@accounts_group.command("password")
@click.argument("email")
@click.password_option(help="New password, asked if not given")
def set_password(email, password):
    """Give an account a new password"""
    with current_app.app_context():
        user = User.query.filter_by(email=email.strip().lower()).first()
        if user is None:
            fail(ValueError("unknown account"))
        try:
            auth.set_password(user, password)
        except auth.AccountError as error:
            fail(error)
        db.session.commit()
        click.echo(f"new password saved for {user.email}")
