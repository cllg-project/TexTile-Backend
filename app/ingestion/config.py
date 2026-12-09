import os
import re

from ..constants import basedir

ASSETS = os.path.join(basedir, "assets")


def data_dir() -> str:
    return os.path.abspath(os.getenv("INGEST_DIR") or os.path.join(basedir, "var", "ingest"))


def path(*parts: str) -> str:
    return os.path.join(data_dir(), *parts)


def rng_path() -> str:
    return os.getenv("INGEST_RNG") or os.path.join(ASSETS, "schema", "cllg-tei.rng")


def sch_path() -> str:
    return os.getenv("INGEST_SCH") or os.path.join(ASSETS, "schema", "cllg-tei.sch")


def html_xsl() -> str:
    from ..transformation import media_transformer
    return media_transformer.xslts["html"]


TEXT_XSL = os.path.join(ASSETS, "xslt", "tei-to-text.xsl")
ELASTIC_XSL = os.path.join(ASSETS, "xslt", "tei-to-elastic.xsl")
SCHXSLT = os.path.join(ASSETS, "schxslt", "pipeline-for-svrl.xsl")
MAPPING = os.path.join(ASSETS, "elastic", "chunks.json")
READER_CSS = os.path.join(ASSETS, "reader", "reader.css")
CONVENTIONS = os.path.join(ASSETS, "reader", "conventions.html")

ROOT_ID = os.getenv("INGEST_ROOT_ID", "root")
ROOT_TITLE = os.getenv("INGEST_ROOT_TITLE", "Biblissima Textes")

CHUNKS_INDEX = os.getenv("ELASTICSEARCH_CHUNKS_INDEX", "chunks")

KINDS = ("internal", "partner", "external")
LANGS = {"la": "lat"}
EDITION_LANGS = {"grc", "lat", "fro", "frm", "fra", "eng", "deu", "ita", "spa", "oci", "dum", "ara", "heb", "syc", "cop"}
CTS_LANGS = {"greekLit": "grc", "latinLit": "lat"}
OUTPUT_VERSION = "1"
UPLOAD = "upload"


def workers() -> int:
    return max(0, int(os.getenv("INGEST_WORKERS", "4")))


def text_timeout() -> int:
    return max(0, int(os.getenv("INGEST_TEXT_TIMEOUT", "900")))


def token() -> str:
    return os.getenv("INGEST_TOKEN", "")


def auto_cite_words() -> int:
    return max(0, int(os.getenv("INGEST_AUTO_CITE_WORDS", "5000")))


def max_zip() -> int:
    return max(1, int(os.getenv("INGEST_MAX_ZIP_MB", "1024"))) * 1024 * 1024


def max_unzipped() -> int:
    return max(1, int(os.getenv("INGEST_MAX_UNZIPPED_MB", "4096"))) * 1024 * 1024


def lemma_python() -> str:
    return os.getenv("LEMMA_PYTHON", "")


def lemma_device() -> str:
    return os.getenv("LEMMA_DEVICE", "cpu")


def lemma_models() -> dict:
    raw = os.getenv("LEMMA_MODELS", "grc=grc,lat=lasla,fro=fro")
    pairs = (item.split("=", 1) for item in raw.split(",") if "=" in item)
    return {lang.strip(): model.strip() for lang, model in pairs}


def lemma_threads() -> int:
    value = os.getenv("LEMMA_THREADS", "").strip()
    return max(0, int(value)) if value else 0


def lemma_nice() -> int:
    return max(0, min(19, int(os.getenv("LEMMA_NICE", "10") or 0)))


def lemma_batch() -> int:
    return max(1, int(os.getenv("LEMMA_BATCH", "16") or 16))


def lemma_quantize() -> bool:
    return os.getenv("LEMMA_QUANTIZE", "1").strip().lower() not in ("0", "false", "no", "off")


def guess_lang(identifier: str) -> str:
    parts = (identifier or "").split(":")
    found = re.search(r"-([a-z]{3})\d*$", parts[-1])
    if found and found.group(1) in EDITION_LANGS:
        return found.group(1)
    if len(parts) > 2 and parts[0] == "urn" and parts[1] == "cts":
        return CTS_LANGS.get(parts[2], "")
    return ""
