from typing import List, Optional, Tuple

from lxml import etree

from . import config

SCH = "http://purl.oclc.org/dsdl/schematron"
SVRL = "http://purl.oclc.org/dsdl/svrl"
TEI = "http://www.tei-c.org/ns/1.0"
SOFT_ROLES = ("nonfatal", "warning", "warn", "info", "information")
MAX_MESSAGES = 20


def clean_schematron(path: str) -> str:
    tree = etree.parse(path)
    patterns = list(tree.iter(f"{{{SCH}}}pattern"))
    abstract = {p.get("id") for p in patterns if p.get("abstract") == "true"}
    for pattern in patterns:
        if pattern.get("is-a") and pattern.get("is-a") not in abstract:
            pattern.getparent().remove(pattern)
    return etree.tostring(tree, encoding="unicode")


def unique(messages: List[str]) -> List[str]:
    return list(dict.fromkeys(messages))[:MAX_MESSAGES]


class Validator:
    def __init__(self, processor, rng: Optional[str] = None, sch: Optional[str] = None):
        self.processor = processor
        self.rng = etree.RelaxNG(etree.parse(rng or config.rng_path()))
        self.schematron = self.compile(sch or config.sch_path())

    def compile(self, sch: str):
        xslt = self.processor.new_xslt30_processor()
        pipeline = xslt.compile_stylesheet(stylesheet_file=config.SCHXSLT)
        compiled = pipeline.transform_to_string(xdm_node=self.processor.parse_xml(xml_text=clean_schematron(sch)))
        return xslt.compile_stylesheet(stylesheet_text=compiled)

    def schematron_messages(self, path: str) -> Tuple[List[str], List[str]]:
        report = self.schematron.transform_to_string(xdm_node=self.processor.parse_xml(xml_file_name=path))
        errors, warnings = [], []
        for item in etree.fromstring(report.encode("utf-8")).iter(f"{{{SVRL}}}failed-assert", f"{{{SVRL}}}successful-report"):
            text = item.find(f"{{{SVRL}}}text")
            message = " ".join("".join(text.itertext()).split()) if text is not None else item.get("test", "")
            (warnings if item.get("role") in SOFT_ROLES else errors).append(f"rule: {message}")
        return errors, warnings

    def check(self, path: str) -> Tuple[List[str], List[str]]:
        try:
            document = etree.parse(path)
        except (etree.XMLSyntaxError, OSError) as error:
            return [f"xml: {str(error)[:200]}"], []
        root = document.getroot()
        if etree.QName(root).localname != "TEI" or etree.QName(root).namespace != TEI:
            return ["xml: the root element is not a TEI element"], []
        errors = []
        if not self.rng.validate(document):
            errors = [f"schema: line {e.line}: {e.message[:200]}" for e in self.rng.error_log]
        rule_errors, warnings = self.schematron_messages(path)
        return unique(errors + rule_errors), unique(warnings)
