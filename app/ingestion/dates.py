"""Dates of works, authors and editions as year ranges, for range queries in Elasticsearch.

A date in the catalogs is free text ("c. 4-3 B.C.", "2nd c. AD", "13e siècle", "c. 441 BC", "1285") or a TEI date
(`@when`, `@notBefore` / `@notAfter`). `parse_range` turns it into {"gte": year, "lte": year} (an `integer_range`
field): negative years are BC (1 BC = -1, there is no year 0), a century is its first and last year.
"""
import re
from typing import Optional

BC = re.compile(r"\b(?:B\.?\s?C\.?(?:E\.?)?|av\.?\s?J\.?-?C\.?)", re.I)
CENTURY = re.compile(r"\b(?:c\.|cent\w*|si[eè]cles?|s\.)|\d(?:st|nd|rd|th|e|er|[eè]me)\b", re.I)
PAREN_DATE = re.compile(r"\(([^()]*\b(?:B\.?\s?C\.?|A\.?\s?D\.?)[^()]*)\)", re.I)


def _year(value: Optional[str]) -> Optional[int]:
    m = re.fullmatch(r"\s*(-?\d{1,4})(?:-\d\d(?:-\d\d)?)?\s*", value or "")
    return int(m.group(1)) if m else None


def _century(n: int, bc: bool) -> tuple:
    return (-n * 100, -(n - 1) * 100 - 1) if bc else ((n - 1) * 100 + 1, n * 100)


def parse_range(text: Optional[str] = None, when: Optional[str] = None, not_before: Optional[str] = None,
                not_after: Optional[str] = None) -> Optional[dict]:
    """{"gte", "lte"} for a TEI date (attributes first) or a free-text date; None when there is nothing to read."""
    lo, hi = _year(not_before), _year(not_after)
    if lo is not None or hi is not None:
        return {"gte": lo if lo is not None else hi, "lte": hi if hi is not None else lo}
    if _year(when) is not None:
        return {"gte": _year(when), "lte": _year(when)}
    numbers = re.findall(r"\d+", text or "")
    if not numbers:
        return None
    bc = bool(BC.search(text))
    nums = [int(n) for n in numbers[:2]]
    if all(n <= 21 for n in nums) and (CENTURY.search(text) or bc or re.search(r"A\.?\s?D\.?", text, re.I)):
        spans = [_century(n, bc) for n in nums]                 # "4-3 B.C." is the 4th and the 3rd centuries
        return {"gte": min(s[0] for s in spans), "lte": max(s[1] for s in spans)}
    if not bc and len(numbers) > 1 and len(numbers[1]) < len(numbers[0]):   # "1961-70" (BC ranges are written "100-50 BC")
        nums[1] = int(numbers[0][:len(numbers[0]) - len(numbers[1])] + numbers[1])
    years = [-n if bc else n for n in nums]
    return {"gte": min(years), "lte": max(years)}


def year_of(text: Optional[str] = None, when: Optional[str] = None) -> Optional[int]:
    """The first year of an edition date ("1961", "Oxford 1970 (1st edn. corr.)")."""
    y = _year(when)
    if y is not None:
        return y
    m = re.search(r"\b(\d{4})\b", text or "")
    return int(m.group(1)) if m else None


def from_description(description: Optional[str]) -> Optional[str]:
    """The work date TLG-style catalogs put in a description: "Theocritus Bucol. (c. 4-3 B.C.), Fragmentum ..." -> "c. 4-3 B.C."
    Only a parenthesis with an era (B.C. / A.D.) counts: "(1950)" is the date of an edition."""
    m = PAREN_DATE.search(description or "")
    return m.group(1).strip() if m else None
