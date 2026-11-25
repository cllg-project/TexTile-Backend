import os
import smtplib
from email.message import EmailMessage

TEXTS = {
    "invite": ("Invitation à Biblissima Textes · Invitation to Biblissima Textes",
               "Bonjour,\n\nVous êtes invité à rejoindre Biblissima Textes. Ouvrez ce lien pour choisir votre mot de passe :\n{link}\n\n"
               "Le lien est valable {days} jours.\n\n---\n\nHello,\n\nYou are invited to join Biblissima Textes. Open this link to choose your password:\n{link}\n\n"
               "The link is valid for {days} days.\n"),
    "signup": ("Votre compte Biblissima Textes · Your Biblissima Textes account",
               "Bonjour,\n\nOuvrez ce lien pour terminer la création de votre compte :\n{link}\n\nLe lien est valable {days} jours.\n\n---\n\n"
               "Hello,\n\nOpen this link to finish creating your account:\n{link}\n\nThe link is valid for {days} days.\n"),
    "reset": ("Nouveau mot de passe · New password",
              "Bonjour,\n\nOuvrez ce lien pour choisir un nouveau mot de passe :\n{link}\n\nLe lien est valable {days} jours. "
              "Si vous n’avez rien demandé, ignorez ce message.\n\n---\n\nHello,\n\nOpen this link to choose a new password:\n{link}\n\n"
              "The link is valid for {days} days. If you did not ask for it, ignore this message.\n"),
}


def configured() -> bool:
    return bool(os.getenv("MAIL_HOST") and os.getenv("MAIL_FROM"))


def send(to: str, purpose: str, link: str, days: int) -> bool:
    if not configured():
        return False
    subject, body = TEXTS[purpose]
    mail = EmailMessage()
    mail["From"], mail["To"], mail["Subject"] = os.getenv("MAIL_FROM"), to, subject
    mail.set_content(body.format(link=link, days=days))
    host, port = os.getenv("MAIL_HOST"), int(os.getenv("MAIL_PORT", "587"))
    secure = os.getenv("MAIL_SECURITY", "starttls").lower()
    try:
        server = smtplib.SMTP_SSL(host, port, timeout=20) if secure == "ssl" else smtplib.SMTP(host, port, timeout=20)
        with server:
            if secure == "starttls":
                server.starttls()
            if os.getenv("MAIL_USER"):
                server.login(os.getenv("MAIL_USER"), os.getenv("MAIL_PASSWORD", ""))
            server.send_message(mail)
    except (OSError, smtplib.SMTPException):
        return False
    return True
