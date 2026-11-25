def init_app(app) -> None:
    from . import models  # noqa: F401
    from .cli import accounts_group
    from .routes import blueprint

    app.register_blueprint(blueprint)
    app.cli.add_command(accounts_group)
