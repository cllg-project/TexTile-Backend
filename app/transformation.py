import os

from app import CustomXSLTransformer, basedir

media_transformer = CustomXSLTransformer(
    {"html": os.getenv("HTML_XSL") or os.path.join(basedir, "assets/xsl.xsl"),
     "text/plain": os.path.join(basedir, "assets/xslt/tei-to-text.xsl")},
)
