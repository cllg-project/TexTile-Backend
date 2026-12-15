import html
import re
from typing import Dict, List, Optional, Tuple

import lxml.html
from lxml import etree

SCOPE = ".bt-tx"
KEEP = {"keyframes", "-webkit-keyframes", "font-face", "property", "counter-style", "font-feature-values", "font-palette-values", "page"}
NEST = {"media", "supports", "container", "layer", "starting-style"}
ROOTS = (":root", "html", "body")
PSEUDO = re.compile(r"::?(?:before|after|first-letter|first-line|marker|selection|placeholder|backdrop|hover|focus|focus-within|focus-visible|active|visited|link|target)(?![\w-])")

TAGS = {
    "a", "abbr", "article", "aside", "b", "bdi", "bdo", "blockquote", "br", "caption", "cite", "code", "col", "colgroup", "dd", "del",
    "details", "dfn", "div", "dl", "dt", "em", "figcaption", "figure", "footer", "h2", "h3", "h4", "h5", "h6", "header", "hr", "i",
    "img", "ins", "kbd", "li", "mark", "ol", "p", "q", "rp", "rt", "ruby", "s", "samp", "section", "small", "span", "strong", "sub",
    "summary", "sup", "table", "tbody", "td", "tfoot", "th", "thead", "time", "tr", "u", "ul", "var", "wbr",
}
ATTRIBUTES = {"class", "id", "lang", "dir", "title", "style", "role", "href", "src", "alt", "width", "height", "colspan", "rowspan", "open", "datetime"}
LINKS = re.compile(r"^(?:https?:|mailto:|#|/|data:image/)", re.I)


class StyleError(ValueError):
    pass


def strip_comments(css: str) -> str:
    out, i, n = [], 0, len(css)
    while i < n:
        c = css[i]
        if c in "\"'":
            j = skip_string(css, i)
            out.append(css[i:j])
            i = j
        elif css.startswith("/*", i):
            j = css.find("*/", i + 2)
            if j < 0:
                raise StyleError("a comment is not closed")
            i = j + 2
        else:
            out.append(c)
            i += 1
    return "".join(out)


def skip_string(css: str, i: int) -> int:
    quote, j = css[i], i + 1
    while j < len(css):
        if css[j] == "\\":
            j += 2
            continue
        if css[j] == quote:
            return j + 1
        if css[j] == "\n":
            break
        j += 1
    raise StyleError("a string is not closed")


def closing(css: str, i: int) -> int:
    depth, j = 1, i + 1
    while j < len(css):
        c = css[j]
        if c in "\"'":
            j = skip_string(css, j)
            continue
        if c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                return j
        j += 1
    raise StyleError("a block is not closed")


def blocks(css: str) -> List[Tuple[str, Optional[str]]]:
    out, i, start, n = [], 0, 0, len(css)
    while i < n:
        c = css[i]
        if c in "\"'":
            i = skip_string(css, i)
            continue
        if c == ";":
            head = css[start:i].strip()
            if head:
                if not head.startswith("@"):
                    raise StyleError(f"a rule has no block: {short(head)}")
                out.append((head, None))
            start = i + 1
        elif c == "{":
            end = closing(css, i)
            out.append((css[start:i].strip(), css[i + 1:end]))
            i = start = end + 1
            continue
        elif c == "}":
            raise StyleError(f"a closing brace has no opening one near {short(css[start:i])}")
        i += 1
    rest = css[start:].strip()
    if rest:
        raise StyleError(f"the file ends inside a rule: {short(rest)}")
    return out


def short(text: str) -> str:
    text = " ".join(text.split())
    return text[:60] + ("..." if len(text) > 60 else "")


def split_list(selector: str) -> List[str]:
    out, depth, start, i = [], 0, 0, 0
    while i < len(selector):
        c = selector[i]
        if c in "\"'":
            i = skip_string(selector, i)
            continue
        if c in "([":
            depth += 1
        elif c in ")]":
            depth -= 1
        elif c == "," and depth == 0:
            out.append(selector[start:i].strip())
            start = i + 1
        i += 1
    out.append(selector[start:].strip())
    return [part for part in out if part]


def first_compound(selector: str) -> Tuple[str, str]:
    depth, i = 0, 0
    while i < len(selector):
        c = selector[i]
        if c in "\"'":
            i = skip_string(selector, i)
            continue
        if c in "([":
            depth += 1
        elif c in ")]":
            depth -= 1
        elif depth == 0 and (c.isspace() or c in ">+~"):
            return selector[:i], selector[i:].strip()
        i += 1
    return selector, ""


def rooted(compound: str) -> bool:
    return any(compound == name or (compound.startswith(name) and not re.match(r"[\w-]", compound[len(name)])) for name in ROOTS)


def scoped(selector: str, scope: str = SCOPE) -> str:
    if selector.startswith(":scope"):
        if first_compound(selector)[1][:1] in ("~", "+"):
            raise StyleError(f"a rule reaches outside the reader text: {short(selector)}")
        return scope + selector[len(":scope"):]
    head, rest = [], selector
    while rest:
        compound, after = first_compound(rest)
        if not rooted(compound):
            break
        head.append(compound)
        rest = after
    if head and rest[:1] in ("~", "+"):
        raise StyleError(f"a rule reaches outside the reader text: {short(selector)}")
    if head:
        return " ".join(head + [scope] + ([rest] if rest else []))
    return f"{scope} {selector}"


def at_name(head: str) -> str:
    match = re.match(r"@([\w-]+)", head)
    return match.group(1).lower() if match else ""


def scope_rules(css: str, scope: str = SCOPE) -> List[str]:
    out = []
    for head, body in blocks(css):
        if head.startswith("@"):
            name = at_name(head)
            if name in ("import", "namespace"):
                raise StyleError(f"@{name} is not allowed, put the rules in the file")
            if name == "charset":
                continue
            if body is None:
                out.append(head + ";")
            elif name in NEST:
                out.append(head + " {\n" + "\n".join(scope_rules(body, scope)) + "\n}")
            elif name in KEEP:
                out.append(head + " {" + body.strip() + "}")
            else:
                raise StyleError(f"@{name} is not supported here")
        elif not head:
            raise StyleError("a block has no selector")
        else:
            out.append(", ".join(scoped(part, scope) for part in split_list(head)) + " {" + body.strip() + "}")
    return out


def scope(css: str, prefix: str = SCOPE) -> str:
    text = strip_comments(css.lstrip("\ufeff"))
    return "\n".join(scope_rules(text, prefix)) + "\n"


def tidy(body: str) -> str:
    body = re.sub(r"\s+", " ", body).strip()
    body = re.sub(r"\s*([:;,{}])\s*", r"\1", body)
    return body.rstrip(";")


def flat(css: str, context: str = "") -> List[Tuple[str, str, str]]:
    out = []
    for head, body in blocks(css):
        if body is None:
            continue
        if head.startswith("@"):
            if at_name(head) in NEST:
                out.extend(flat(body, (context + " " if context else "") + " ".join(head.split())))
            continue
        for part in split_list(head):
            out.append((context, " ".join(part.split()), tidy(body)))
    return out


def rule_map(css: str) -> Dict[Tuple[str, str], str]:
    found: Dict[Tuple[str, str], str] = {}
    for context, selector, body in flat(strip_comments(css)):
        key = (context, selector)
        found[key] = found[key] + ";" + body if key in found else body
    return found


def only_vars(body: str) -> bool:
    parts = [part for part in body.split(";") if part.strip()]
    return bool(parts) and all(part.strip().startswith("--") for part in parts)


def target(selector: str) -> str:
    return PSEUDO.sub("", scoped(selector)).strip() or SCOPE


def changes(before: str, after: str) -> List[dict]:
    old, new = rule_map(before), rule_map(after)
    out = []
    for key in list(new) + [key for key in old if key not in new]:
        state = "added" if key not in old else "removed" if key not in new else "changed" if old[key] != new[key] else ""
        if state:
            body, aim = new.get(key) or old.get(key) or "", target(key[1])
            out.append({"selector": key[1], "media": key[0], "state": state, "target": aim, "vars": only_vars(body) and aim.endswith(SCOPE)})
    return out


def fragment(text: str) -> List:
    text = text.lstrip("\ufeff").strip()
    if not text:
        return []
    if re.search(r"<body[\s>]", text, re.I):
        body = lxml.html.document_fromstring(text).find("body")
        parts = ([body.text] if body is not None and body.text and body.text.strip() else []) + (list(body) if body is not None else [])
        return parts
    return lxml.html.fragments_fromstring(text)


def legend(text: str) -> str:
    try:
        parts = fragment(text)
    except (etree.ParserError, ValueError) as error:
        raise StyleError(f"the file cannot be read as html: {error}")
    wrong = []
    for part in parts:
        if isinstance(part, str):
            continue
        for element in part.iter():
            if not isinstance(element.tag, str):
                continue
            if element.tag not in TAGS:
                wrong.append(f"<{element.tag}>")
            for name, value in element.attrib.items():
                if name.startswith("data-") or name.startswith("aria-"):
                    continue
                if name not in ATTRIBUTES or (name in ("href", "src") and not LINKS.match(value.strip())):
                    wrong.append(name)
    if wrong:
        raise StyleError("not allowed in the conventions: " + ", ".join(sorted(set(wrong))))
    return "".join(part if isinstance(part, str) else lxml.html.tostring(part, encoding="unicode") for part in parts)


DROP = {"script", "style", "iframe", "object", "embed", "form", "input", "button", "select", "textarea", "link", "meta", "base",
        "template", "svg", "math", "head", "title", "noscript", "frame", "frameset", "applet", "audio", "video", "canvas"}


def clean(text: str, tags: set, attributes: set, data: bool = False) -> str:
    text = (text or "").strip()
    if not text:
        return ""
    try:
        parts = lxml.html.fragments_fromstring(text)
    except (etree.ParserError, ValueError):
        return html.escape(text)
    box = lxml.html.Element("div")
    for part in parts:
        if isinstance(part, str):
            if len(box):
                box[-1].tail = (box[-1].tail or "") + part
            else:
                box.text = (box.text or "") + part
        else:
            box.append(part)
    for element in list(box.iter()):
        if element is box:
            continue
        if not isinstance(element.tag, str):
            element.drop_tree()
            continue
        if element.tag in DROP:
            element.drop_tree()
            continue
        if element.tag not in tags:
            element.drop_tag()
            continue
        for name, value in list(element.attrib.items()):
            kept = name in attributes or (data and name.startswith("data-"))
            if name in ("href", "src") and not LINKS.match(value.strip()):
                kept = False
            if name.startswith("on") or not kept:
                del element.attrib[name]
        if element.tag == "a" and element.get("href", "").startswith("http"):
            element.set("rel", "noopener noreferrer")
            element.set("target", "_blank")
    out = (box.text or "") + "".join(lxml.html.tostring(child, encoding="unicode") for child in box)
    return out.strip()
