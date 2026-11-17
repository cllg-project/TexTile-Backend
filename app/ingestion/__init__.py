def init_app(app) -> None:
    from . import models  # noqa: F401
    from .cli import register
    from .routes import add_routes

    register(app)
    add_routes(app)
