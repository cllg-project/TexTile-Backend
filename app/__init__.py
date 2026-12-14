import os

from flask import Flask, jsonify
from flask_cors import CORS

from dapytains.app.app import create_app

# Base
from .constants import basedir
app = Flask(__name__)

# Load environment variables for configurable origins
# Try to use python-dotenv if available for local development
try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    # dotenv is optional; if not installed, environment variables from the process are used
    pass

# Default CORS origins
default_allowed_origins = [
    "http://localhost:3000",
    "http://localhost:8080", 
    "http://localhost:5173"
]

# Read ALLOWED_ORIGINS from env as comma-separated list. If not set, use defaults.
raw_allowed = os.getenv("ALLOWED_ORIGINS")
if raw_allowed:
    # Split on commas and strip whitespace
    allowed_origins = [o.strip() for o in raw_allowed.split(',') if o.strip()]
else:
    allowed_origins = default_allowed_origins

CORS(app, origins=allowed_origins)

# Links in API responses follow the public address of the site (see app/public_url.py)
from .public_url import configure_public_url
configure_public_url(app)

# Database configuration
default_db_path = os.path.join(basedir, 'app.db')
db_path = os.environ.get('DATABASE_PATH', default_db_path)
app.config['SQLALCHEMY_DATABASE_URI'] = f'sqlite:///{db_path}'
app.config['SQLALCHEMY_TRACK_MODIFICATIONS'] = False
app.config['SQLALCHEMY_ENGINE_OPTIONS'] = {'connect_args': {'timeout': int(os.environ.get('DATABASE_TIMEOUT', '30'))}}

from sqlalchemy import event
from sqlalchemy.engine import Engine


@event.listens_for(Engine, "connect")
def sqlite_wal(connection, record):
    if os.environ.get('DATABASE_WAL', 'true').lower() in ('0', 'false', 'no') or type(connection).__module__ != 'sqlite3':
        return
    cursor = connection.cursor()
    try:
        cursor.execute('PRAGMA journal_mode=WAL')
        cursor.execute('PRAGMA synchronous=NORMAL')
    except Exception:
        pass
    finally:
        cursor.close()

# Importing our customization
from .search_routes import add_search_routes
from .prerendering import CustomXSLTransformer, change_document_route, DiskPrerenderedCache
from .paginated_collection import change_collection_route, install_templates
from .transformation import media_transformer
from .cli import register_cli

_, db = create_app(app, media_transformer=media_transformer)
install_templates()

from .db_changes import apply_db_changes
apply_db_changes(db)

db.init_app(app)
register_cli(app)

from .accounts import init_app as init_accounts
init_accounts(app)
from .ingestion import init_app as init_ingestion
init_ingestion(app)
add_search_routes(app)
change_document_route(app, media_transformer)
change_collection_route(app, media_types=sorted(list(media_transformer.supported_media_types) + ["text/tab-separated-values"]))

from .cache import add_browser_cache
add_browser_cache(app)

# Health check endpoint
@app.route('/health')
def health_check():
    """Health check endpoint for load balancers"""
    try:
        # Check database connection
        with app.app_context():
            from sqlalchemy import text
            db.session.execute(text('SELECT 1'))

        return jsonify({
            'status': 'ok',
            'service': 'dts-api',
            'database': 'connected'
        }), 200
    except Exception as e:
        return jsonify({
            'status': 'error',
            'service': 'dts-api',
            'database': 'disconnected',
            'error': str(e)
        }), 500
