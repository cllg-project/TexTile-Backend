"""Reading chunks for TEI texts: ref ranges of pleasant reading length.

    from dapytains.tei.document import Document
    from textile.chunker import default_chunker, build_profile

    chunks = default_chunker(Document(path))                    # nothing else needed
    profile = build_profile(documents)                          # corpus-level, hand-editable dict
    chunks = default_chunker(doc, profile=profile, target=1200)

Everything is read through dapytains and Saxon (the document's own XPath processor): no lxml.

The rules, in short (see the README for the rationale):

* the atoms are the LEAF refs of the citation tree; a cut only falls after a leaf ref, never inside a
  ref, and sub-ref markup (<p>, <l>, <sp> ...) is only read to SCORE the boundaries between refs;
* every non-leaf citeType gets a role, from the data: `hard` (never grouped: a chunk never spans two
  units of it), `soft` (preferred cut, small units may be grouped);
* boundaries are mandatory (a new hard unit), forbidden (they would cut something that must stay
  whole) or have a strength 1-8; chunks are chosen by dynamic programming (Knuth-Plass style).

Functions: genre, flatten, roles, score, break_segment, describe (+ analyze, which chains the first four).
"""
import re
from collections import Counter
from dataclasses import dataclass, field
from statistics import median
from typing import Iterable, Optional

from dapytains.tei.document import get_xpath_proc

SEP = "¦"
GAP = "[\u2026]"
DEFAULT_TARGET = {"words": 1500, "lines": 120}
MIN_RATIO, MAX_RATIO = 0.5, 1.6
MANDATORY = 10            # cut_strength_after of a cut forced by a hard unit
OUT_OF_BAND = 1000        # penalty of a chunk outside [min, max], plus 1000 per target of overflow
SHORT_SPEECH = 8          # a speech shorter than this (lines) is not cut
STICHOMYTHIA = 3          # alternating 1-2 line speeches
CHORUS = "strophe|epode|stasimon|parodos|choral"   # antistrophe contains strophe
# In a long verse unit (bigger than max, counted in lines) a cut is preferred after a line that ends with a
# sentence-ending mark: . ! ? ; (also the Greek question mark U+037E) or an ellipsis, possibly followed by closing
# quotes or brackets. The ano teleia (·) is a pause, not an end, so it does not count.
HARD_PUNCT = re.compile("[.!?;\u037e\u2026][\"'\u00bb\u201d\u2019)\\]\\s]*$")
HARD_PUNCT_STRENGTH = 4                              # between a new paragraph (3) and a new <lg> (5)


@dataclass
class Chunk:
    start: str                       # first leaf ref
    end: str                         # last leaf ref
    size: int
    unit: str                        # "words" | "lines"
    title: str
    speaker_at_start: Optional[str]
    starts_mid_speech: bool
    cut_strength_after: Optional[int]    # strength of the cut after this chunk (10 = hard unit), None for the last
    warnings: list = field(default_factory=list)


@dataclass
class Leaf:
    """What the markup says about one leaf ref."""
    ref: str
    ancestors: tuple = ()            # indices (in Analysis.units) of the enclosing non-leaf units, outermost first
    words: int = 0
    lines: int = 0
    sp: str = ""                     # id of the enclosing <sp>
    speaker: str = ""
    sp_lines: int = 0                # lines of the whole speech
    lg: str = ""
    lg_type: str = ""
    p: str = ""
    heads: frozenset = frozenset()   # ids of the <head> elements that open at (or before) this leaf
    cards: frozenset = frozenset()
    chorus: bool = False
    part_first: str = ""             # @part of the first / last <l>
    part_last: str = ""
    first_words: str = ""
    ends_hard: bool = False          # the last line ends with a sentence-ending mark
    size: int = 0                    # in the size unit


@dataclass
class Unit:
    """A non-leaf unit of the tree."""
    type: str
    ref: str
    parent: Optional[int]
    first: int = 0                   # index of its first / last leaf
    last: int = 0
    size: int = 0


@dataclass
class Analysis:
    leaves: list
    units: list
    roles: dict                      # citeType -> {"role", "median", "p10", "p90", "reason"}
    genre: str
    unit: str
    target: int
    min: int
    max: int
    mandatory: list                  # per boundary b (between leaf b-1 and b), b = 1 .. n-1 ; index 0 unused
    forbidden: list
    strength: list
    warnings: list = field(default_factory=list)


# --------------------------------------------------------------------------- genre

def genre(text) -> tuple:
    """('drama' | 'verse' | 'prose', 'lines' | 'words'). Drama if <sp> is present; verse if most of the text is in <l>."""
    xp = get_xpath_proc(text.xml, processor=text.xml_processor)

    def num(expr):
        r = xp.evaluate_single(expr)
        return float(r.string_value) if r is not None else 0.0

    has_l = num("count(/TEI/text//l)") > 0
    if num("count(/TEI/text//sp)") > 0:
        return "drama", ("lines" if has_l else "words")
    in_l = num("sum(/TEI/text/body//l[not(.//l)] ! string-length(normalize-space(.)))")
    total = num("string-length(normalize-space(string(/TEI/text/body)))")
    if has_l and total and in_l > total / 2:
        return "verse", "lines"
    return "prose", "words"


# --------------------------------------------------------------------------- flatten

# One evaluation per leaf. $c is the content of the leaf: the leaf itself, or, for an empty milestone
# (<lb/>, <cb/>, <milestone/>), the siblings that follow it up to the next leaf.
_NOISE = "self::pb or self::cb or self::lb or self::milestone"
_OUTLINE = ("normalize-space(string-join(({x})/descendant-or-self::node()[not(ancestor-or-self::note)][self::text() or self::gap]"
            " ! (if (self::gap) then '{gap}' else string(.)), ''))")
_FEATURES = """
let $c := {content}
return string-join((
  string(count(tokenize(normalize-space(string-join($c ! string(.), ' ')), '\\s+')[. != ''])),
  string(count($c/descendant-or-self::l)),
  generate-id(ancestor::sp[1]),
  normalize-space(string((ancestor::sp[1]/speaker, ancestor::sp[1]/@who)[1])),
  string(count(ancestor::sp[1]//l)),
  generate-id(ancestor::lg[1]),
  string(ancestor::lg[1]/@type),
  generate-id(ancestor-or-self::p[1]),
  string-join(($c/descendant-or-self::head | ancestor-or-self::*/preceding-sibling::*[not({noise})][1]/self::head) ! generate-id(.), ','),
  string-join(($c/descendant-or-self::milestone[@unit='card'] | ancestor-or-self::*/preceding-sibling::*[not(self::pb or self::cb or self::lb)][1]/self::milestone[@unit='card']) ! generate-id(.), ','),
  if (exists(ancestor::sp[1]/speaker[matches(., 'chor', 'i')]) or matches(string(ancestor::sp[1]/@who), 'chor', 'i')
      or matches(string(ancestor::lg[1]/@type), '{chorus}', 'i')) then '1' else '0',
  string(($c/descendant-or-self::l)[1]/@part),
  string(($c/descendant-or-self::l)[last()]/@part),
  string-join(subsequence(tokenize({outline}, '\\s+'), 1, 8), ' '),
  let $t := normalize-space(string-join($c ! string(.), ' ')) return substring($t, max((1, string-length($t) - 3)))
), '{sep}')
""".replace("{noise}", _NOISE).replace("{chorus}", CHORUS).replace("{sep}", SEP).replace("{outline}", _OUTLINE.format(x="$c", gap=GAP))
_PLAIN = _FEATURES.replace("{content}", ".")
_MILESTONE_NEXT = _FEATURES.replace("{content}", "following-sibling::node()[. << $next]")
_MILESTONE_LAST = _FEATURES.replace("{content}", "following-sibling::node()")
_EMPTY_MILESTONE = re.compile(r"\}(milestone|pb|cb|lb)$")


def _is_empty_milestone(node) -> bool:
    return bool(_EMPTY_MILESTONE.search(node.name or "")) and not node.string_value


def flatten(text, tree: str) -> tuple:
    """The leaf refs in order, each with the features read from its markup, and the non-leaf units."""
    cs = text.citeStructure[tree]
    leaves, units = [], []

    def walk(u, parent, ancestors):
        if not u.children:
            leaves.append(Leaf(ref=u.ref, ancestors=ancestors))
            return
        idx = len(units)
        units.append(Unit(type=u.citeType, ref=u.ref, parent=parent, first=len(leaves)))
        for c in u.children:
            walk(c, idx, ancestors + (idx,))
        units[idx].last = len(leaves) - 1

    for top in text.get_reffs(tree):
        walk(top, None, ())

    xp = get_xpath_proc(text.xml, processor=text.xml_processor)
    xp.declare_variable("next")
    nodes = [cs.resolve_node(leaf.ref) for leaf in leaves]
    for i, (leaf, node) in enumerate(zip(leaves, nodes)):
        if node is None:
            continue
        xp.set_context(xdm_item=node)
        if _is_empty_milestone(node):
            if i + 1 < len(nodes) and nodes[i + 1] is not None:
                xp.set_parameter("next", nodes[i + 1])
                query = _MILESTONE_NEXT
            else:
                query = _MILESTONE_LAST
        else:
            query = _PLAIN
        f = xp.evaluate_single(query).string_value.split(SEP)
        leaf.words, leaf.lines = int(f[0]), int(f[1])
        leaf.sp, leaf.speaker, leaf.sp_lines = f[2], f[3], int(f[4])
        leaf.lg, leaf.lg_type, leaf.p = f[5], f[6], f[7]
        leaf.heads = frozenset(x for x in f[8].split(",") if x)
        leaf.cards = frozenset(x for x in f[9].split(",") if x)
        leaf.chorus = f[10] == "1"
        leaf.part_first, leaf.part_last, leaf.first_words = f[11], f[12], f[13]
        leaf.ends_hard = bool(HARD_PUNCT.search(f[14]))
    return leaves, units


def measure(leaves, units, unit: str):
    """Leaf and unit sizes in the size unit (lines count at least 1 for a leaf that holds text)."""
    for leaf in leaves:
        leaf.size = leaf.words if unit == "words" else (leaf.lines or (1 if leaf.words else 0))
    prefix = [0]
    for leaf in leaves:
        prefix.append(prefix[-1] + leaf.size)
    for u in units:
        u.size = prefix[u.last + 1] - prefix[u.first]
    return prefix


# --------------------------------------------------------------------------- roles

def _percentile(values, q):
    s = sorted(values)
    return s[min(len(s) - 1, int(q * len(s)))]


def role_stats(units) -> dict:
    """Per citeType: median / p10 / p90 of the sizes of its (non-leaf) units, and its usual parent type."""
    sizes, parents, depth, depth_of = {}, {}, {}, {}
    for i, u in enumerate(units):
        d = 0 if u.parent is None else depth_of[u.parent] + 1
        depth_of[i] = d
        depth[u.type] = min(d, depth.get(u.type, d))
        sizes.setdefault(u.type, []).append(u.size)
        p = units[u.parent].type if u.parent is not None else None
        parents.setdefault(u.type, Counter())[None if p == u.type else p] += 1
    return {t: {"median": median(v), "p10": _percentile(v, 0.1), "p90": _percentile(v, 0.9),
                "parent": parents[t].most_common(1)[0][0], "depth": depth[t], "n": len(v)} for t, v in sizes.items()}


def roles(units, min_size: int, profile: Optional[dict] = None, text_id: Optional[str] = None) -> dict:
    """citeType -> role. From the profile (with the text's overrides) when it knows the type, else from the
    text itself: a type is `hard` when its median unit size is >= min_size, `soft` otherwise; and never
    `hard` below a `soft` parent."""
    stats = role_stats(units)
    given = ((profile or {}).get("cite_types") or {})
    override = (((profile or {}).get("text_overrides") or {}).get(text_id) or {})
    out = {}
    for t in sorted(stats, key=lambda t: stats[t]["depth"]):
        st = stats[t]
        if t in override:
            role, reason = override[t]["role"], override[t].get("reason", "text override")
        elif t in given:
            role, reason = given[t]["role"], given[t].get("reason", "profile")
        elif st["median"] >= min_size:
            role, reason = "hard", f"median {st['median']:g} >= min {min_size}"
        else:
            role, reason = "soft", f"median {st['median']:g} < min {min_size}"
        if role == "hard" and out.get(st["parent"], {}).get("role") == "soft":
            role, reason = "soft", f"parent {st['parent']} is soft"
        out[t] = {"role": role, "median": st["median"], "p10": st["p10"], "p90": st["p90"], "reason": reason}
    return out


# --------------------------------------------------------------------------- score

def _container_sizes(leaves, units, total):
    """Per boundary b: size of the smallest unit holding both leaf b-1 and leaf b (the whole text if none)."""
    out = [total] * len(leaves)
    for b in range(1, len(leaves)):
        for a in reversed(leaves[b].ancestors):
            if units[a].first <= b - 1:
                out[b] = units[a].size
                break
    return out


def score(leaves, units, role_of: dict, unit: str = "words", max_size: Optional[int] = None) -> tuple:
    """Per boundary b (between leaf b-1 and leaf b): mandatory, forbidden, strength."""
    n = len(leaves)
    long_verse = _container_sizes(leaves, units, sum(l.size for l in leaves)) if unit == "lines" and max_size else None
    mandatory, forbidden, strength = [False] * n, [False] * n, [1] * n

    def starts(i):  # units that open at leaf i
        return [units[a] for a in leaves[i].ancestors if units[a].first == i]

    # speeches that make a stichomythia: >= 3 consecutive 1-2 line speeches, each by another speaker
    speeches, i = [], 0
    while i < n:
        if leaves[i].sp:
            j = i
            while j + 1 < n and leaves[j + 1].sp == leaves[i].sp:
                j += 1
            speeches.append((i, j))
            i = j + 1
        else:
            i += 1
    run = []
    for a, b in speeches:
        short = leaves[a].sp_lines <= 2
        alternates = bool(run) and run[-1][1] + 1 == a and leaves[run[-1][0]].speaker != leaves[a].speaker
        if short and (not run or alternates):
            run.append((a, b))
        else:
            _forbid_run(run, forbidden)
            run = [(a, b)] if short else []
    _forbid_run(run, forbidden)

    for b in range(1, n):
        prev, cur = leaves[b - 1], leaves[b]
        new = starts(b)
        if any(role_of.get(u.type, {}).get("role") == "hard" for u in new):
            mandatory[b] = True
        if prev.part_last in ("I", "M") or cur.part_first in ("M", "F"):
            forbidden[b] = True                                     # a line split across two refs
        if prev.sp and cur.sp == prev.sp and cur.sp_lines < SHORT_SPEECH:
            forbidden[b] = True                                     # a short speech
        if "strophe" in prev.lg_type.lower().replace("anti", "") and "antistrophe" in cur.lg_type.lower():
            forbidden[b] = True                                     # strophe | antistrophe
        s = 1
        if cur.p and cur.p != prev.p:
            s = 3
        if long_verse and long_verse[b] > max_size and prev.ends_hard:
            s = HARD_PUNCT_STRENGTH
        if (cur.lg and cur.lg != prev.lg) or (prev.sp and cur.sp != prev.sp and prev.sp_lines >= 5):
            s = 5
        if cur.chorus != prev.chorus:
            s = 6
        if cur.cards - prev.cards:
            s = 7
        if any(role_of.get(u.type, {}).get("role") == "soft" for u in new) or (cur.heads - prev.heads):
            s = 8
        strength[b] = MANDATORY if mandatory[b] else s
    return mandatory, forbidden, strength


def _forbid_run(run, forbidden):
    if len(run) >= STICHOMYTHIA:
        for (_, end) in run[:-1]:
            forbidden[end + 1] = True


# --------------------------------------------------------------------------- analyze

def analyze(text, tree: Optional[str] = None, profile: Optional[dict] = None, target: Optional[int] = None,
            min_size: Optional[int] = None, max_size: Optional[int] = None, text_id: Optional[str] = None) -> Analysis:
    tree = tree or text.default_tree
    kind, unit = genre(text)
    warnings = []
    params = (profile or {}).get("parameters") or {}
    if params and params.get("unit") not in (None, unit):
        warnings.append(f"profile is in {params['unit']}, this text in {unit}: profile parameters ignored")
        params = {}
    # an explicit target re-derives min and max (unless given too); otherwise the profile's, then the defaults
    target_ = target or params.get("target") or DEFAULT_TARGET[unit]
    inherited = {} if target else params
    min_ = min_size or inherited.get("min") or round(MIN_RATIO * target_)
    max_ = max_size or inherited.get("max") or round(MAX_RATIO * target_)
    leaves, units = flatten(text, tree)
    measure(leaves, units, unit)
    role_of = roles(units, min_, profile, text_id or text_id_of(text))
    mandatory, forbidden, strength = score(leaves, units, role_of, unit, max_)
    return Analysis(leaves, units, role_of, kind, unit, target_, min_, max_, mandatory, forbidden, strength, warnings)


def text_id_of(text, fallback: Optional[str] = None) -> Optional[str]:
    """An identifier for a document: the edition's urn (@n of the edition div), else /TEI/@xml:id."""
    xp = get_xpath_proc(text.xml, processor=text.xml_processor)
    r = xp.evaluate_single("(/TEI/text/body/div[@type='edition']/@n, /TEI/@xml:id)[1]")
    return r.string_value if r is not None else fallback


# --------------------------------------------------------------------------- break

def _cost(size, a: Analysis) -> float:
    if a.min <= size <= a.max:
        return ((size - a.target) / a.target) ** 2 * 100
    edge = a.min if size < a.min else a.max
    return ((edge - a.target) / a.target) ** 2 * 100 + OUT_OF_BAND * (1 + abs(size - edge) / a.target)


def break_segment(a: Analysis, lo: int, hi: int, prefix: list, locked: set) -> list:
    """Cut leaves lo..hi-1 into chunks (list of (first, last+1)), only at allowed boundaries."""
    if a.min <= prefix[hi] - prefix[lo] <= a.max:
        return [(lo, hi)]                                        # fast path
    allowed = lambda b: lo < b < hi and not a.forbidden[b] and b not in locked
    INF = float("inf")
    best, back = {lo: 0.0}, {}
    for j in range(lo + 1, hi + 1):
        if j != hi and not allowed(j):
            continue
        cand, i = INF, j - 1
        found = False
        while i >= lo:
            if i == lo or allowed(i):
                size = prefix[j] - prefix[i]
                if found and size > 2 * a.max:
                    break
                found = True
                c = best[i] + _cost(size, a) + ((10 - a.strength[i]) * 5 if i > lo else 0)
                if c < cand:
                    cand, back[j] = c, i
            i -= 1
        best[j] = cand
    cuts, j = [], hi
    while j > lo:
        cuts.append((back[j], j))
        j = back[j]
    return cuts[::-1]


def _locked(a: Analysis) -> set:
    """Boundaries inside a soft unit that fits [min, max]: it stays one chunk."""
    out = set()
    for u in a.units:
        if a.roles[u.type]["role"] == "soft" and a.min <= u.size <= a.max:
            out.update(range(u.first + 1, u.last + 1))
    return out


# --------------------------------------------------------------------------- describe

def describe(text, a: Analysis, tree: str, ranges: list) -> list:
    xp = get_xpath_proc(text.xml, processor=text.xml_processor)
    cs = text.citeStructure[tree]
    n = len(a.leaves)
    chunks = []
    for lo, hi in ranges:
        first = a.leaves[lo]
        size = sum(leaf.size for leaf in a.leaves[lo:hi])
        warnings = []
        if size > a.max:
            warnings.append(f"{size} {a.unit} > max {a.max}" + (": a single leaf ref" if hi - lo == 1 else ": no allowed cut"))
        elif size < a.min:
            warnings.append(f"{size} {a.unit} < min {a.min}: bounded by hard boundaries")
        prev = a.leaves[lo - 1] if lo else None
        mid = bool(first.sp) and prev is not None and prev.sp == first.sp
        chunks.append(Chunk(start=first.ref, end=a.leaves[hi - 1].ref, size=size, unit=a.unit,
                            title=" ".join(_title(xp, cs, first, prev).split()), speaker_at_start=first.speaker or None,
                            starts_mid_speech=mid, cut_strength_after=a.strength[hi] if hi < n else None,
                            warnings=warnings))
    return chunks


def _title(xp, cs, first: Leaf, prev: Optional[Leaf]) -> str:
    """<head> that opens here, else a card / argument, else the first words."""
    node = cs.resolve_node(first.ref)
    outline = _OUTLINE.format(x=".", gap=GAP)
    if node is not None:
        xp.set_context(xdm_item=node)
        new_heads = first.heads - (prev.heads if prev else frozenset())
        got = xp.evaluate(
            "(descendant-or-self::head | ancestor-or-self::*/preceding-sibling::*[not(" + _NOISE + ")][1]/self::head)"
            " ! (generate-id(.) || '" + SEP + "' || " + outline + ")") or []
        for item in got:
            gid, _, txt = item.string_value.partition(SEP)
            if gid in new_heads and txt:
                return txt
        for expr in ("(descendant-or-self::milestone[@unit='card'] | ancestor-or-self::*/preceding-sibling::*[not(self::pb or self::cb or self::lb)][1]"
                     "/self::milestone[@unit='card'])[1] ! (" + outline + "[. != ''], @n)[1]",
                     "(descendant-or-self::argument)[1] ! " + outline):
            r = xp.evaluate_single(expr)
            if r is not None and r.string_value:
                return r.string_value
    return first.first_words


# --------------------------------------------------------------------------- public API

def chunk_text(text, tree: Optional[str] = None, profile: Optional[dict] = None, target: Optional[int] = None,
               min_size: Optional[int] = None, max_size: Optional[int] = None) -> tuple:
    """(chunks, analysis): the chunks of default_chunker and what they were computed from (leaves, roles ...)."""
    tree = tree or text.default_tree
    a = analyze(text, tree, profile, target, min_size, max_size)
    n = len(a.leaves)
    if not n:
        return [], a
    prefix = [0]
    for leaf in a.leaves:
        prefix.append(prefix[-1] + leaf.size)
    locked = _locked(a)
    cuts = [0] + [b for b in range(1, n) if a.mandatory[b]] + [n]
    ranges = []
    for lo, hi in zip(cuts, cuts[1:]):
        ranges += break_segment(a, lo, hi, prefix, locked)
    chunks = describe(text, a, tree, ranges)
    chunks[0].warnings += a.warnings
    return chunks, a


def default_chunker(text, tree: Optional[str] = None, profile: Optional[dict] = None, target: Optional[int] = None,
                    min_size: Optional[int] = None, max_size: Optional[int] = None) -> list:
    """Split `text` (a dapytains Document) into reading chunks: contiguous ref ranges."""
    return chunk_text(text, tree, profile, target, min_size, max_size)[0]


# --------------------------------------------------------------------------- corpus profile

def build_profile(texts: Iterable, target: Optional[int] = None) -> dict:
    """Roles per citeType over a corpus (sizes pooled across the texts), and per-text overrides.

    `texts` are dapytains Documents, or (id, Document) pairs. The result is a plain dict, meant to be
    edited by hand and passed to default_chunker(profile=...)."""
    items = []
    for k, t in enumerate(texts):
        tid, doc = t if isinstance(t, tuple) else (text_id_of(t), t)
        items.append((tid or f"text{k}", doc))
    kinds = [(tid,) + genre(doc) for tid, doc in items]
    unit = Counter(u for _, _, u in kinds).most_common(1)[0][0] if kinds else "words"
    target_ = target or DEFAULT_TARGET[unit]
    min_, max_ = round(MIN_RATIO * target_), round(MAX_RATIO * target_)

    pooled, per_text, skipped = [], {}, []
    for tid, doc in items:
        _, u = genre(doc)
        if u != unit:
            skipped.append(tid)
            continue
        leaves, units = flatten(doc, doc.default_tree)
        measure(leaves, units, unit)
        pooled += units
        per_text[tid] = units
    # pool the units of the whole corpus; parents are indices, so re-base them on the pooled list
    base, rebased = 0, []
    for tid in per_text:
        for u in per_text[tid]:
            rebased.append(Unit(u.type, u.ref, None if u.parent is None else u.parent + base, u.first, u.last, u.size))
        base += len(per_text[tid])
    corpus = roles(rebased, min_)
    for t, r in corpus.items():
        r["reason"] += f" (pooled over {len(per_text)} texts)"

    overrides = {}
    for tid, units in per_text.items():
        mine = roles(units, min_)
        for t, r in mine.items():
            c = corpus[t]
            ratio = r["median"] / c["median"] if c["median"] else 1
            if r["role"] != c["role"] and not 0.5 <= ratio <= 2:
                overrides.setdefault(tid, {})[t] = {
                    "role": r["role"], "median": r["median"],
                    "reason": f"median {r['median']:g} in this text vs {c['median']:g} in the corpus ({r['reason']})"}
    profile = {"parameters": {"target": target_, "min": min_, "max": max_, "unit": unit},
               "cite_types": corpus, "text_overrides": overrides}
    if skipped:
        profile["skipped_texts"] = {"reason": f"not measured in {unit}", "texts": skipped}
    return profile
