#!/usr/bin/env python3
"""Maintenance tool for the Sanzu docs site (pubhtml/). Standard library only.

  python3 pubhtml/tools/site.py sync    rewrite generated regions in every page, search-index.json,
                                        sitemap.xml and robots.txt (run after any page edit)
  python3 pubhtml/tools/site.py check   fail if anything is stale or broken (what `make check` runs)

Pages are plain HTML. Regions between <!-- site:NAME --> and <!-- /site:NAME --> are generated
from tools/site.json and the page itself; never edit inside them. Everything else is authored.
The site's domain, repo URL and nav order live only in tools/site.json.
"""
import html
import json
import os
import re
import subprocess
import sys
from html.parser import HTMLParser
from urllib.parse import urlsplit

SITE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPO = os.path.dirname(SITE)
CFG = json.load(open(os.path.join(SITE, "tools", "site.json"), encoding="utf-8"))
BASE = CFG["base_url"].rstrip("/")
GH = CFG["repo"].rstrip("/")
BRANCH = CFG["branch"]
VER = CFG["documents_version"]

PAGES = []  # (path, nav title, section title, index in section, section size)
for sec in CFG["sections"]:
    for i, (path, title) in enumerate(sec["pages"]):
        PAGES.append((path, title, sec["title"], i + 1, len(sec["pages"])))
NAV_PATHS = [p[0] for p in PAGES]
ALL_PATHS = NAV_PATHS + CFG.get("extra_pages", [])

REGION_RE = r"<!-- site:{0} -->.*?<!-- /site:{0} -->"
REGIONS = ["head", "header", "nav", "sheet", "toc", "pagefoot", "footer"]


def esc(s):
    return html.escape(s, quote=True)


def rel_prefix(path):
    if path == "404.html":
        return "/"  # served for any URL depth, so it uses root-absolute paths
    depth = path.count("/")
    return "../" * depth


def canonical(path):
    if path == "index.html":
        return BASE + "/"
    if path.endswith("/index.html"):
        return BASE + "/" + path[: -len("index.html")]
    return BASE + "/" + path


def strip_tags(s):
    return html.unescape(re.sub(r"<[^>]+>", "", s)).strip()


def slugify(text):
    s = re.sub(r"[^a-z0-9]+", "-", strip_tags(text).lower()).strip("-")
    return s or "section"


def page_title(src):
    m = re.search(r"<title>(.*?)</title>", src, re.S)
    return strip_tags(m.group(1)) if m else ""


def page_desc(src):
    m = re.search(r'<meta name="description" content="([^"]*)"', src)
    return html.unescape(m.group(1)).strip() if m else ""


def page_sources(src):
    m = re.search(r'<meta name="sanzu:source" content="([^"]*)"', src)
    return m.group(1).split() if m else []


def article(src):
    m = re.search(r"<article\b[^>]*>(.*)</article>", src, re.S)
    return m.group(1) if m else ""


def add_heading_ids(src):
    """Give every h2/h3 inside <article> an id (slug of its text) when it has none."""
    m = re.search(r"(<article\b[^>]*>)(.*)(</article>)", src, re.S)
    if not m:
        return src
    body = m.group(2)
    used = set(re.findall(r'\bid="([^"]+)"', src))

    def fix(h):
        level, attrs, inner = h.group(1), h.group(2) or "", h.group(3)
        if re.search(r'\bid="', attrs):
            return h.group(0)
        base = slugify(inner)
        sid, n = base, 2
        while sid in used:
            sid, n = f"{base}-{n}", n + 1
        used.add(sid)
        return f'<h{level} id="{sid}"{attrs}>{inner}</h{level}>'

    body = re.sub(r"<h([234])(\s[^>]*)?>(.*?)</h\1>", fix, body, flags=re.S)
    return src[: m.start(2)] + body + src[m.end(2):]


def headings(src):
    out = []
    for m in re.finditer(r'<h([23])\b[^>]*\bid="([^"]+)"[^>]*>(.*?)</h\1>', article(src), re.S):
        out.append((int(m.group(1)), m.group(2), strip_tags(m.group(3))))
    return out


# ---------------------------------------------------------------- generated regions

ICON_GH = ('<svg class="icon" viewBox="0 0 16 16" width="18" height="18" aria-hidden="true" focusable="false">'
           '<path fill="currentColor" d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 '
           '0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 '
           '1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15'
           '-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82'
           '.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93'
           '-.01 2.2 0 .21.15.46.55.38A8.013 8.013 0 0016 8c0-4.42-3.58-8-8-8z"/></svg>')
ICON_MENU = ('<svg class="icon" viewBox="0 0 20 20" width="20" height="20" aria-hidden="true" focusable="false">'
             '<path d="M3 5h14M3 10h14M3 15h14" stroke="currentColor" stroke-width="1.8" stroke-linecap="round"/></svg>')
ICON_THEME = ('<svg class="icon" viewBox="0 0 20 20" width="18" height="18" aria-hidden="true" focusable="false">'
              '<circle cx="10" cy="10" r="7" fill="none" stroke="currentColor" stroke-width="1.6"/>'
              '<path d="M10 3a7 7 0 0 1 0 14z" fill="currentColor"/></svg>')
ICON_SEARCH = ('<svg class="icon" viewBox="0 0 20 20" width="16" height="16" aria-hidden="true" focusable="false">'
               '<circle cx="8.5" cy="8.5" r="5.5" fill="none" stroke="currentColor" stroke-width="1.7"/>'
               '<path d="M12.6 12.6 17 17" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"/></svg>')


def gen_head(path, src):
    r = rel_prefix(path)
    title, desc = page_title(src), page_desc(src)
    url = canonical(path)
    lines = [
        f'<link rel="canonical" href="{esc(url)}">',
        '<meta property="og:type" content="website">',
        '<meta property="og:site_name" content="Sanzu">',
        f'<meta property="og:title" content="{esc(title)}">',
        f'<meta property="og:description" content="{esc(desc)}">',
        f'<meta property="og:url" content="{esc(url)}">',
        f'<meta property="og:image" content="{esc(BASE)}/assets/og-card.png">',
        '<meta property="og:image:width" content="1200">',
        '<meta property="og:image:height" content="630">',
        '<meta name="twitter:card" content="summary_large_image">',
        '<meta name="theme-color" content="#0b2540">',
        f'<link rel="icon" href="{r}favicon.svg" type="image/svg+xml">',
        f'<link rel="icon" href="{r}assets/favicon-32.png" sizes="32x32" type="image/png">',
        f'<link rel="apple-touch-icon" href="{r}assets/apple-touch-icon.png">',
        f'<link rel="preload" href="{r}assets/fonts/public-sans-latin.woff2" as="font" type="font/woff2" crossorigin>',
        f'<link rel="stylesheet" href="{r}assets/css/site.css">',
        f'<script src="{r}assets/js/theme.js"></script>',
        f'<script src="{r}assets/js/site.js" defer></script>',
    ]
    if path == "404.html":
        lines = [l for l in lines if not l.startswith('<link rel="canonical"') and 'og:url' not in l]
        lines.insert(0, '<meta name="robots" content="noindex">')
    return "\n".join(lines)


def gen_header(path, src):
    r = rel_prefix(path)
    return f"""<a class="skip-link" href="#main">Skip to content</a>
<header class="masthead">
  <div class="masthead-row">
    <button class="nav-toggle js-only" type="button" aria-controls="sidebar" aria-expanded="false">{ICON_MENU}<span class="visually-hidden">Menu</span></button>
    <a class="brand" href="{r}index.html"><picture><source media="(max-width: 640px)" srcset="{r}assets/sanzu-mark.svg" width="36" height="36"><img src="{r}assets/sanzu-logo-dark.svg" alt="Sanzu" width="124" height="36"></picture></a>
    <span class="brand-rev" title="This site documents Sanzu {VER}">rev {VER}</span>
    <div class="search js-only" role="search">
      <label class="visually-hidden" for="search-input">Search the documentation</label>
      <span class="search-icon">{ICON_SEARCH}</span>
      <input id="search-input" class="search-input" type="search" placeholder="Search docs" autocomplete="off" spellcheck="false" data-index="{r}search-index.json" data-root="{r}" aria-controls="search-results" aria-expanded="false" aria-autocomplete="list">
      <kbd class="search-key" aria-hidden="true">/</kbd>
      <div id="search-results" class="search-results" role="listbox" aria-label="Search results" hidden></div>
    </div>
    <a class="masthead-link" href="{GH}">{ICON_GH}<span class="masthead-link-text">GitHub</span></a>
    <button class="theme-toggle js-only" type="button" aria-label="Switch colour theme" title="Switch colour theme">{ICON_THEME}</button>
  </div>
</header>"""


def gen_nav(path, src):
    r = rel_prefix(path)
    out = ['<nav class="sidebar" id="sidebar" aria-label="Documentation">']
    for sec in CFG["sections"]:
        out.append(f'  <div class="nav-section">\n    <h2 class="nav-heading">{esc(sec["title"])}</h2>\n    <ol class="nav-list">')
        for p, t in sec["pages"]:
            cur = ' aria-current="page"' if p == path else ""
            out.append(f'      <li><a href="{r}{p}"{cur}>{esc(t)}</a></li>')
        out.append("    </ol>\n  </div>")
    out.append("</nav>")
    return "\n".join(out)


def gh_blob(p):
    return f"{GH}/blob/{BRANCH}/{p}"


def gen_sheet(path, src):
    info = next((x for x in PAGES if x[0] == path), None)
    srcs = page_sources(src) or [f"pubhtml/{path}"]
    links = "".join(f'<a href="{esc(gh_blob(s))}">{esc(s).replace("/", "/<wbr>")}</a>' for s in srcs)
    cells = []
    if info:
        cells.append(("Section", esc(info[2])))
        cells.append(("Sheet", f"{info[3]} of {info[4]}"))
    cells.append(("Revision", esc(VER)))
    cells.append(("Source" if len(srcs) == 1 else "Sources", links))
    wide = {"Section", "Source", "Sources"} if info else {"Revision", "Source", "Sources"}
    body = "\n".join(
        f'  <div class="sheet-cell{" sheet-cell-wide" if k in wide else ""}"><dt>{k}</dt><dd>{v}</dd></div>'
        for k, v in cells)
    return f'<dl class="sheet">\n{body}\n</dl>'


def gen_toc(path, src):
    hs = headings(src)
    if '<meta name="sanzu:toc" content="off">' in src or sum(1 for h in hs if h[0] == 2) < 2:
        return ""
    tree = []  # [(id, text, [(id, text), ...])]
    for level, hid, text in hs:
        if level == 2 or not tree:
            tree.append((hid, text, []))
        else:
            tree[-1][2].append((hid, text))
    out = ['<aside class="toc" aria-labelledby="toc-heading">',
           '  <p class="toc-heading" id="toc-heading">On this sheet</p>', '  <ol>']
    for hid, text, subs in tree:
        if subs:
            out.append(f'    <li><a href="#{hid}">{esc(text)}</a>\n      <ol>')
            out += [f'        <li><a href="#{s}">{esc(t)}</a></li>' for s, t in subs]
            out.append('      </ol>\n    </li>')
        else:
            out.append(f'    <li><a href="#{hid}">{esc(text)}</a></li>')
    out.append('  </ol>\n</aside>')
    return "\n".join(out)


def gen_pagefoot(path, src):
    r = rel_prefix(path)
    parts = []
    if path in NAV_PATHS:
        i = NAV_PATHS.index(path)
        prev_p = PAGES[i - 1] if i > 0 else None
        next_p = PAGES[i + 1] if i + 1 < len(PAGES) else None
        cells = []
        if prev_p:
            cells.append(f'  <a class="pager-prev" href="{r}{prev_p[0]}" rel="prev"><span class="pager-dir">Previous</span><span class="pager-title">{esc(prev_p[1])}</span></a>')
        if next_p:
            cells.append(f'  <a class="pager-next" href="{r}{next_p[0]}" rel="next"><span class="pager-dir">Next</span><span class="pager-title">{esc(next_p[1])}</span></a>')
        parts.append('<nav class="pager" aria-label="Previous and next sheet">\n' + "\n".join(cells) + "\n</nav>")
    parts.append(
        '<p class="billing">'
        f'<a href="{esc(GH)}/edit/{BRANCH}/pubhtml/{esc(path)}">Edit this page on GitHub</a>'
        f'<span class="billing-sep" aria-hidden="true"></span><a href="{esc(gh_blob("pubhtml/" + path))}">View page source</a>'
        f'<span class="billing-sep" aria-hidden="true"></span><span>Documents Sanzu {esc(VER)}</span></p>'
    )
    return "\n".join(parts)


def gen_footer(path, src):
    r = rel_prefix(path)
    return f"""<footer class="site-footer">
  <div class="footer-row">
    <img class="footer-mark" src="{r}assets/sanzu-mark.svg" alt="" width="28" height="28">
    <p class="footer-text">Sanzu is a self-hosted NetFlow, IPFIX and sFlow pipeline built from goflow2, Kafka, Redpanda Connect, ClickHouse and Grafana. Licensed under the Apache License 2.0.</p>
    <ul class="footer-links">
      <li><a href="{GH}">Source on GitHub</a></li>
      <li><a href="{GH}/blob/{BRANCH}/CHANGELOG.md">CHANGELOG.md</a></li>
      <li><a href="{r}releases/index.html">Release notes</a></li>
    </ul>
  </div>
</footer>"""


GENERATORS = {"head": gen_head, "header": gen_header, "nav": gen_nav, "sheet": gen_sheet,
              "toc": gen_toc, "pagefoot": gen_pagefoot, "footer": gen_footer}


def render(path, src):
    src = add_heading_ids(src)
    for name in REGIONS:
        pat = re.compile(REGION_RE.format(name), re.S)
        if pat.search(src):
            body = GENERATORS[name](path, src)
            block = f"<!-- site:{name} -->\n{body}\n<!-- /site:{name} -->" if body else f"<!-- site:{name} --><!-- /site:{name} -->"
            src = pat.sub(lambda _m: block, src, count=1)
    return src


# ---------------------------------------------------------------- search index, sitemap, robots

class TextOf(HTMLParser):
    SKIP = {"script", "style", "svg", "button"}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts, self.skip = [], 0

    def handle_starttag(self, tag, attrs):
        if tag in self.SKIP:
            self.skip += 1
        elif tag in ("p", "li", "td", "th", "h2", "h3", "h4", "pre", "dt", "dd", "br", "div"):
            self.parts.append(" ")

    def handle_endtag(self, tag):
        if tag in self.SKIP and self.skip:
            self.skip -= 1

    def handle_data(self, data):
        if not self.skip:
            self.parts.append(data)

    def text(self):
        return re.sub(r"\s+", " ", "".join(self.parts)).strip()


def gen_index(pages):
    entries = []
    for path, title, section, _, _ in PAGES:
        src = pages[path]
        body = re.sub(r"<!-- site:\w+ -->.*?<!-- /site:\w+ -->", " ", article(src), flags=re.S)
        p = TextOf()
        p.feed(body)
        entries.append({
            "u": path, "t": page_title(src).replace(" · Sanzu", ""), "s": section,
            "d": page_desc(src), "h": [[h[1], h[2]] for h in headings(src)], "x": p.text()[:16000],
        })
    return json.dumps(entries, ensure_ascii=False, separators=(",", ":")) + "\n"


def gen_sitemap():
    urls = "\n".join(f"  <url><loc>{esc(canonical(p))}</loc></url>" for p in NAV_PATHS)
    return ('<?xml version="1.0" encoding="UTF-8"?>\n'
            '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n' + urls + "\n</urlset>\n")


def gen_robots():
    return f"User-agent: *\nAllow: /\n\nSitemap: {BASE}/sitemap.xml\n"


def read(p):
    with open(os.path.join(SITE, p), encoding="utf-8") as f:
        return f.read()


def outputs():
    """Every generated file as {relative path: expected content}."""
    pages = {}
    for p in ALL_PATHS:
        if os.path.exists(os.path.join(SITE, p)):
            pages[p] = render(p, read(p))
    out = dict(pages)
    if all(p in pages for p in NAV_PATHS):
        out["search-index.json"] = gen_index(pages)
    out["sitemap.xml"] = gen_sitemap()
    out["robots.txt"] = gen_robots()
    return out


def cmd_sync():
    missing = [p for p in ALL_PATHS if not os.path.exists(os.path.join(SITE, p))]
    for p, content in outputs().items():
        full = os.path.join(SITE, p)
        old = read(p) if os.path.exists(full) else None
        if old != content:
            with open(full, "w", encoding="utf-8") as f:
                f.write(content)
            print(f"wrote {p}")
    if missing:
        print("pages listed in tools/site.json but not written yet (search index not rebuilt):", " ".join(missing))
    return 0


# ---------------------------------------------------------------- checks

class Links(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.refs, self.ids, self.errors = [], [], []
        self.stack = []

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        for k, v in attrs:
            if k == "id":
                self.ids.append(v)
            if k == "style":
                self.errors.append(f"inline style attribute on <{tag}> (CSP forbids it; use a class)")
            if k.startswith("on"):
                self.errors.append(f"inline event handler {k} on <{tag}> (CSP forbids it)")
        if tag == "a" and "name" in a:
            self.ids.append(a["name"])
        if tag == "a" and "href" in a:
            self.refs.append(("a", a["href"]))
        for k in ("src", "poster", "data"):
            if k in a:
                self.refs.append(("res", a[k]))
        if tag == "link" and "href" in a and a.get("rel") != "canonical":
            self.refs.append(("res", a["href"]))
        if "srcset" in a:
            for part in a["srcset"].split(","):
                if part.strip():
                    self.refs.append(("res", part.strip().split()[0]))
        if tag in ("image", "use") and ("href" in a or "xlink:href" in a):
            self.refs.append(("res", a.get("href") or a.get("xlink:href")))
        if tag == "script" and "src" not in a and a.get("type") != "application/json":
            self.errors.append("inline <script> (CSP forbids it; put code in assets/js/)")
        if tag == "img" and "alt" not in a:
            self.errors.append(f"<img src={a.get('src')!r}> has no alt attribute")
        if tag == "meta" and a.get("http-equiv", "").lower() == "refresh":
            self.errors.append("meta refresh")
        if tag == "form" and a.get("action", "").startswith("http"):
            self.refs.append(("res", a["action"]))
        if tag == "iframe":
            self.errors.append("<iframe> not allowed")


def git_has(ref, path):
    try:
        return subprocess.run(["git", "-C", REPO, "cat-file", "-e", f"{ref}:{path}"],
                              capture_output=True).returncode == 0
    except OSError:
        return True  # no git: cannot check tagged paths


def check_repo_link(url):
    """Links into this repo on GitHub must name a file that exists at that ref."""
    m = re.match(re.escape(GH) + r"/(blob|tree|edit|raw)/([^/#?]+)/([^#?]*)", url)
    if not m:
        return None
    ref, p = m.group(2), m.group(3).rstrip("/")
    if not p:
        return None
    if ref == BRANCH:
        return None if os.path.exists(os.path.join(REPO, p)) else f"{url}: {p} does not exist in this checkout"
    return None if git_has(ref, p) else f"{url}: {p} does not exist at {ref}"


def cmd_check(only=None):
    """only: list of path prefixes; report problems in those pages only, and accept links to
    pages listed in tools/site.json that other authors have not written yet."""
    errors = []
    expected = outputs()

    # 1. every page listed exists, and every generated file is up to date
    for p in ALL_PATHS:
        if not os.path.exists(os.path.join(SITE, p)):
            errors.append(f"{p}: listed in tools/site.json but missing")
    for p, content in expected.items():
        full = os.path.join(SITE, p)
        if not os.path.exists(full) or read(p) != content:
            errors.append(f"{p}: stale or missing generated content (run: python3 pubhtml/tools/site.py sync)")
    if "search-index.json" not in expected:
        errors.append("search-index.json: cannot be built until every page exists")

    # 2. every html file is in the nav (no orphans), has a title, description and the markers
    html_files = []
    for root, dirs, files in os.walk(SITE):
        dirs[:] = [d for d in dirs if d not in ("tools", ".impeccable", "node_modules")]
        for f in files:
            if f.endswith(".html"):
                html_files.append(os.path.relpath(os.path.join(root, f), SITE).replace(os.sep, "/"))
    for p in sorted(html_files):
        if p not in ALL_PATHS:
            errors.append(f"{p}: not listed in tools/site.json")
    ids_by_page = {}
    refs_by_page = {}
    for p in sorted(html_files):
        src = read(p)
        if not page_title(src):
            errors.append(f"{p}: missing <title>")
        if not page_desc(src):
            errors.append(f"{p}: missing <meta name=\"description\">")
        elif len(page_desc(src)) > 200:
            errors.append(f"{p}: description longer than 200 characters")
        if '<html lang="en"' not in src:
            errors.append(f'{p}: missing <html lang="en">')
        if p in ALL_PATHS:
            for name in ("head", "header", "footer") + (("nav", "pagefoot") if p in NAV_PATHS else ()):
                if f"<!-- site:{name} -->" not in src:
                    errors.append(f"{p}: missing region marker <!-- site:{name} -->")
            if '<main id="main" tabindex="-1">' not in src:
                errors.append(f'{p}: missing <main id="main" tabindex="-1"> (skip-link target)')
            if p in NAV_PATHS and src.count("<h1") != 1:
                errors.append(f"{p}: needs exactly one <h1>")
        lp = Links()
        lp.feed(src)
        errors += [f"{p}: {e}" for e in lp.errors]
        dup = {i for i in lp.ids if lp.ids.count(i) > 1}
        if dup:
            errors.append(f"{p}: duplicate ids {sorted(dup)}")
        ids_by_page[p] = set(lp.ids)
        refs_by_page[p] = lp.refs

    # 3. links: internal targets and anchors resolve; nothing external is loaded; external
    #    anchors go only to github.com; links into this repo name existing files
    for p, refs in refs_by_page.items():
        for kind, ref in refs:
            ref = html.unescape(ref)
            u = urlsplit(ref)
            if u.scheme in ("mailto", "tel"):
                continue
            if u.scheme or ref.startswith("//"):
                if kind == "res":
                    errors.append(f"{p}: loads external resource {ref}")
                elif u.netloc != "github.com":
                    errors.append(f"{p}: external link {ref} (only github.com links are allowed)")
                else:
                    e = check_repo_link(ref)
                    if e:
                        errors.append(f"{p}: {e}")
                continue
            if u.scheme == "data":
                continue
            if p == "404.html" and ref.startswith("/"):
                target = ref.lstrip("/").split("#")[0]
            elif ref.startswith("/"):
                errors.append(f"{p}: root-absolute link {ref} (use a relative path so the site works offline)")
                continue
            else:
                target = os.path.normpath(os.path.join(os.path.dirname(p), u.path)).replace(os.sep, "/") if u.path else p
            if target.endswith("/") or os.path.isdir(os.path.join(SITE, target)):
                target = target.rstrip("/") + "/index.html"
                if kind == "a":
                    errors.append(f"{p}: link {ref} points at a directory; link the index.html file (works offline)")
            if target.startswith(".."):
                errors.append(f"{p}: link {ref} leaves the site folder")
                continue
            if not os.path.exists(os.path.join(SITE, target)):
                if not (only and target in ALL_PATHS):
                    errors.append(f"{p}: broken link {ref}")
                continue
            if u.fragment and target.endswith(".html"):
                if target not in ids_by_page:
                    lp = Links()
                    lp.feed(read(target))
                    ids_by_page[target] = set(lp.ids)
                if u.fragment not in ids_by_page[target]:
                    errors.append(f"{p}: broken anchor {ref}")

    # 4. CSS and JS load nothing external
    for root, dirs, files in os.walk(os.path.join(SITE, "assets")):
        for f in files:
            full = os.path.join(root, f)
            relp = os.path.relpath(full, SITE)
            if f.endswith(".css"):
                for ref in re.findall(r"url\(\s*['\"]?([^'\")]+)", open(full, encoding="utf-8").read()):
                    if re.match(r"(https?:)?//", ref):
                        errors.append(f"{relp}: loads external {ref}")
                    elif not ref.startswith("data:") and not os.path.exists(os.path.normpath(os.path.join(root, ref.split("#")[0].split("?")[0]))):
                        errors.append(f"{relp}: url({ref}) does not exist")
                if "@import" in open(full, encoding="utf-8").read():
                    errors.append(f"{relp}: @import not allowed")
            if f.endswith(".js"):
                js = open(full, encoding="utf-8").read()
                for ref in re.findall(r"['\"`](https?://[^'\"`]+)", js):
                    if not ref.startswith("https://github.com/"):
                        errors.append(f"{relp}: references external URL {ref}")

    # 5. release notes carry every version in CHANGELOG.md
    cl = os.path.join(REPO, "CHANGELOG.md")
    if os.path.exists(cl) and os.path.exists(os.path.join(SITE, "releases/index.html")):
        rel = read("releases/index.html")
        for v in re.findall(r"^## \[(\d+\.\d+\.\d+[^\]]*)\]", open(cl, encoding="utf-8").read(), re.M):
            if f'id="v{v}"' not in rel:
                errors.append(f'releases/index.html: no section id="v{v}" for CHANGELOG.md version {v}')

    if only:
        errors = [e for e in errors if any(e.startswith(o) for o in only)]
        html_files = [f for f in html_files if any(f.startswith(o) for o in only)]
    if errors:
        for e in errors:
            print("FAIL", e)
        print(f"site check: {len(errors)} problem(s) in {len(html_files)} pages")
        return 1
    print(f"site check: OK ({len(html_files)} pages, links, anchors, metadata, search index, release notes)")
    return 0


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "check"
    if cmd == "sync":
        sys.exit(cmd_sync())
    if cmd == "check":
        # optional: --only learn/,architecture/delivery.html  (a coder checking just their pages)
        only = sys.argv[sys.argv.index("--only") + 1].split(",") if "--only" in sys.argv else None
        sys.exit(cmd_check(only))
    print(__doc__)
    sys.exit(2)
