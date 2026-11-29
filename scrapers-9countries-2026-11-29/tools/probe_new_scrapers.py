#!/usr/bin/env python3
"""Probe the six new portals from the VPS and say what each parser actually got.

This is the missing verification step for the 2026-11-29 nine-country build. The
container those scrapers were written in cannot reach any of the six hosts, so
every CSS selector in them is a guess and the parsers fall back to a
structure-agnostic card finder. This script answers, against the real pages:

  * does the path we intend to use actually come back 200, or an anti-bot page?
  * is the listing data in __NEXT_DATA__, in JSON-LD, or only in the markup?
  * which parser path fires, and how many cards does it find per page?
  * do the rents, rooms and sizes it extracts look like real local prices?

Run it BEFORE unpausing anything. If a scraper reports kept=0, or a median that
is obviously wrong for the city, fix the parser - do not unpause.

Usage, on the VPS, from the dags directory:

    cd ~/airflow/dags
    ~/airflow/bin/python tools/probe_new_scrapers.py              # all six
    ~/airflow/bin/python tools/probe_new_scrapers.py KH PG        # just some
    ~/airflow/bin/python tools/probe_new_scrapers.py --save /tmp/probe
    ~/airflow/bin/python tools/probe_new_scrapers.py --file /tmp/probe/KH.html KH
    ~/airflow/bin/python tools/probe_new_scrapers.py --diagnose KH   # what IS on it
    ~/airflow/bin/python tools/probe_new_scrapers.py --robots     # robots only
    ~/airflow/bin/python tools/probe_new_scrapers.py --azerbaijan # bina.az check

It only ever GETs the listing path each scraper is written to use, one page per
site, and it never writes to the database.
"""
import argparse
import json
import os
import re
import sys
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/124.0 Safari/537.36")

#: code -> (module path, page-1 URL, the robots path to check, locale)
SITES = {
    "KH": ("packages.cambodia.kh_extr",
           "https://www.realestate.com.kh/rent/phnom-penh/",
           "/rent/phnom-penh/", "en-US"),
    "PG": ("packages.papua_new_guinea.pg_extr",
           "https://www.hausples.com.pg/rent/port-moresby/",
           "/rent/port-moresby/", "en-AU"),
    "DO": ("packages.dominican_republic.do_extr",
           "https://www.corotos.com.do/sc/inmuebles-en-alquiler/apartamentos",
           "/sc/inmuebles-en-alquiler/apartamentos", "es-DO"),
    "TT": ("packages.trinidad_tobago.tt_extr",
           "https://propsnoop.com/action/for-rent/",
           "/action/for-rent/", "en-TT"),
    "BS": ("packages.bahamas.bs_extr",
           "https://www.bettermcrbahamas.com/rentals/bhs/list-view/",
           "/rentals/bhs/list-view/", "en-BS"),
    "JM": ("packages.jamaica.jm_extr",
           "https://www.propertyadsja.com/search.asp?SearchParish=1"
           "&SearchListingType=2&SearchPropertyType=1",
           "/search.asp", "en-JM"),
}

#: Azerbaijan was reported BLOCKED on 2026-11-29: arenda.az disallows its only
#: listing path (/filtirli-axtaris/), and bina.az and tap.az refused every fetch
#: from the research container - which may have been about that container's IP
#: rather than about us. These two URLs are here so the VPS can settle it. If
#: bina.az answers 200 from the VPS and its robots.txt allows the rent path, an
#: AZ_BINA scraper becomes worth building (the existing AZ scraper reads
#: gunlukevler.az, a DAILY-let site, and multiplies by 30).
AZ_CHECKS = [
    "https://bina.az/robots.txt",
    "https://www.bina.az/robots.txt",
    "https://tap.az/robots.txt",
    "https://arenda.az/robots.txt",
    "https://bina.az/kiraye/menziller",
]


def get(url, timeout=40):
    """Plain GET. Returns (status, body_text, error)."""
    req = urllib.request.Request(url, headers={
        "User-Agent": UA,
        "Accept": "text/html,application/xhtml+xml,text/plain,*/*",
        "Accept-Language": "en;q=0.9",
    })
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            body = r.read().decode("utf-8", "replace")
            return r.status, body, None
    except Exception as e:
        code = getattr(e, "code", None)
        return code, "", f"{type(e).__name__}: {e}"


BLOCK_TITLES = ("just a moment", "attention required", "access denied",
                "security check", "verifying you are human", "ddos-guard",
                "are you a robot", "captcha")


def looks_blocked(html):
    m = re.search(r"<title[^>]*>(.*?)</title>", html or "", re.I | re.S)
    title = (m.group(1) if m else "").strip().lower()[:120]
    hit = [b for b in BLOCK_TITLES if b in title]
    return (title, hit)


# ------------------------------------------------------------------- robots
def robots_report(code):
    module, url, path, _ = SITES[code]
    host = re.match(r"(https?://[^/]+)", url).group(1)
    status, body, err = get(f"{host}/robots.txt")
    print(f"\n--- {code}  {host}/robots.txt")
    if err:
        print(f"    FETCH FAILED  {err}")
        print(f"    cannot confirm the rules from here; do NOT unpause {code} "
              f"until robots.txt has been read")
        return
    print(f"    status {status}, {len(body)} bytes")

    # the rules that apply to User-agent: * only
    star, current = [], None
    for line in body.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        key, _, value = line.partition(":")
        key, value = key.strip().lower(), value.strip()
        if key == "user-agent":
            current = value
        elif current == "*" and key in ("disallow", "allow", "crawl-delay"):
            star.append((key, value))

    delays = [v for k, v in star if k == "crawl-delay"]
    if delays:
        print(f"    Crawl-delay: {delays[0]}  <-- the scraper must sleep at least this")
    hits = []
    for key, value in star:
        if key != "disallow" or not value:
            continue
        pattern = "^" + re.escape(value).replace(r"\*", ".*")
        if re.match(pattern, path):
            hits.append(value)
    print(f"    checking our path {path!r} against {len(star)} rules for '*'")
    if hits:
        print(f"    *** DISALLOWED by {hits} - this scraper must not run ***")
    else:
        print(f"    OK: not disallowed for User-agent: *")


# -------------------------------------------------------------------- probe
def probe(code, html, label):
    module_path, url, _, _ = SITES[code]
    __import__(module_path)
    mod = sys.modules[module_path]

    print(f"\n=== {code}  ({label})")
    title, blocked = looks_blocked(html)
    print(f"    {len(html)} bytes, <title> {title!r}")
    if blocked:
        print(f"    *** looks like an anti-bot page ({blocked}) - stop here, do "
              f"not try to evade it ***")
        return

    from packages._helpers import structured as S
    nd = S.next_data(html)
    ld = S.json_ld(html)
    print(f"    __NEXT_DATA__: {'present' if nd else 'absent'}   "
          f"JSON-LD blocks: {len(ld)}")

    if code in ("KH", "PG"):
        from packages._helpers import nextjs_listings as NL
        print(f"    site total: {NL.total_listings(html)}   "
              f"last page: {NL.last_page(html)}")
        rows, seen, skipped, how = NL.parse_page(html, "Probe", mod.CFG)
    elif code == "JM":
        print(f"    site total: {mod.total_listings(html)}")
        rows, seen, skipped, how = mod.parse_page(html, "Probe", 155.0)
    elif code == "DO":
        rows, seen, skipped, how = mod._parse_page_factory(62.0, {})(html)
    elif code == "TT":
        rows, seen, skipped, how = mod._parse_page_factory(6.8, {})(html)
    else:
        rows, seen, skipped, how = mod._parse_page(html)

    print(f"    parser path: {how}")
    print(f"    cards seen: {seen}   rows kept: {len(rows)}   skipped: {skipped}")
    if not rows and len(html) < 20000:
        # bettermcrbahamas.com answers a plain GET with 2.5 KB, status 202, no
        # title and no links at all. That is a challenge or a JS shell, not a
        # thin results page, and no parser fix can help it.
        links = html.count("<a ")
        print(f"    *** this is not a results page: {len(html):,} bytes, "
              f"{links} <a> tags. A plain GET cannot read this site - the page "
              f"is a challenge or a JS shell. Nothing to fix in the parser; the "
              f"only thing that might read it is the stealth browser the "
              f"scrapers themselves use, which dry-test exercises. ***")
        return
    if not rows:
        print(f"    *** kept 0 rows. The parser does not understand this page. "
              f"Fix {module_path} before unpausing. ***")
        return

    rents = sorted(r["rent"] for r in rows)
    sizes = [r["size"] for r in rows if r.get("size")]
    mid = rents[len(rents) // 2]
    print(f"    rent on this page: min {rents[0]:,.0f}  median {mid:,.0f}  "
          f"max {rents[-1]:,.0f}  ({mod.CURRENCY})")
    print(f"    bounds are {mod.RENT_MIN:,}-{mod.RENT_MAX:,}; "
          f"{sum(1 for r in rents if not mod.RENT_MIN <= r <= mod.RENT_MAX)} "
          f"of {len(rents)} rows fall outside and would be dropped")
    print(f"    real sizes on the card: {len(sizes)} of {len(rows)}"
          + (f", median {sorted(sizes)[len(sizes) // 2]:,.0f} m2" if sizes else ""))
    print(f"    rooms seen: "
          f"{sorted({r['rooms'] for r in rows})}")
    # 170 characters, not 90: the rental PERIOD is the highest-risk field in this
    # batch (PG is weekly, BS mixes daily in) and it is only visible in the card
    # text, so the sample has to be long enough to show "K4,000/wk".
    for row in rows[:4]:
        print(f"      rent={row['rent']:>12,.0f}  rooms={row['rooms']}  "
              f"size={row['size']}")
        print(f"            {row['description'][:170]!r}")


# ----------------------------------------------------------------- diagnose
def _walk(blob, path="", depth=0, out=None):
    """Every list-of-dicts in a JSON blob, with where it is and what keys it has."""
    if out is None:
        out = []
    if depth > 9:
        return out
    if isinstance(blob, list):
        dicts = [x for x in blob if isinstance(x, dict)]
        if len(dicts) >= 2:
            keys = sorted({k for d in dicts[:5] for k in d})
            out.append((path or "[]", len(blob), keys))
        for i, item in enumerate(blob[:3]):
            _walk(item, f"{path}[{i}]", depth + 1, out)
    elif isinstance(blob, dict):
        for key, value in blob.items():
            _walk(value, f"{path}.{key}" if path else key, depth + 1, out)
    return out


def diagnose(code, html, label):
    """Say what is actually in the page, so the parser can be fixed from facts.

    `probe` answers "did it work". This answers "what is there", which is what
    you need when probe says kept=0: where the listing data lives, how the price
    is marked up, and what the block around it looks like.
    """
    module_path, _, _, _ = SITES[code]
    __import__(module_path)
    mod = sys.modules[module_path]
    from packages._helpers import cards as C, structured as S
    from bs4 import BeautifulSoup

    print(f"\n=== {code} DIAGNOSE  ({label})")
    title, blocked = looks_blocked(html)
    print(f"    {len(html):,} bytes, <title> {title!r}")
    if blocked:
        print(f"    *** anti-bot page ({blocked}) - nothing below is meaningful ***")
        return

    nd = S.next_data(html)
    print(f"\n    __NEXT_DATA__: {'present' if nd else 'absent'}")
    if nd:
        print(f"      top-level keys: {sorted(nd)}")
        for path, n, keys in _walk(nd)[:12]:
            print(f"      {n:>5} items at {path}")
            print(f"            keys: {keys[:18]}")
    ld = S.json_ld(html)
    print(f"    JSON-LD blocks: {len(ld)}")
    for block in ld[:6]:
        if isinstance(block, dict):
            print(f"      @type={block.get('@type')!r} keys={sorted(block)[:14]}")

    price_re = getattr(mod, "PRICE_RE", C.PRICE_RE)
    print(f"\n    price pattern in use: {price_re.pattern[:90]}")
    raw = price_re.findall(re.sub(r"<[^>]+>", " ", html))
    print(f"    raw text matches for it, tags stripped: {len(raw)}")
    print(f"      first few: {raw[:8]}")

    soup = BeautifulSoup(html, "html.parser")
    nodes = soup.find_all(string=price_re)
    anchors = C._price_elements(soup, price_re)
    print(f"    matching single TEXT NODES: {len(nodes)}   "
          f"matching ELEMENTS: {len(anchors)}")
    if nodes == [] and anchors:
        print(f"      (the price is split across text nodes - element matching "
              f"is what finds it)")

    links = soup.find_all("a", href=True)
    ad = [a for a in links if C._is_ad_link(a['href'])]
    print(f"\n    <a href> count: {len(links)}, of which look like an ad: {len(ad)}")
    shapes = {}
    for a in links:
        shape = re.sub(r"\d+", "N", str(a["href"]).split("?")[0])[:70]
        shapes[shape] = shapes.get(shape, 0) + 1
    for shape, n in sorted(shapes.items(), key=lambda kv: -kv[1])[:12]:
        mark = "ad" if C._is_ad_link(shape.replace("N", "123456")) else "  "
        print(f"      {n:>4} {mark} {shape}")

    print(f"\n    the climb from the first few prices - this is what find_cards does")
    for anchor in anchors[:3]:
        print(f"      price block <{anchor.name} class={anchor.get('class')}> "
              f"{C._text(anchor)[:60]!r}")
        node = anchor
        for step in range(7):
            node = node.parent
            if node is None or node.name in (None, "html"):
                break
            text = C._text(node)
            hrefs = C._ad_hrefs(node)
            verdict = ("TOO LONG, climb stops" if len(text) > C.MAX_CARD_CHARS
                       else "a grid, climb stops" if len(hrefs) > 1
                       else "CARD" if hrefs else "no ad link yet, keep climbing")
            print(f"        +{step + 1} <{node.name} class={str(node.get('class'))[:40]}> "
                  f"chars={len(text)} ads={len(hrefs)}  {verdict}")
            if verdict != "no ad link yet, keep climbing":
                break

    classes = {}
    for el in soup.find_all(True):
        for cls in el.get("class") or ():
            if re.search(r"card|list|item|prop|result|ad|tile", cls, re.I):
                classes[cls] = classes.get(cls, 0) + 1
    print(f"\n    card-ish class names, most common first")
    for cls, n in sorted(classes.items(), key=lambda kv: -kv[1])[:15]:
        print(f"      {n:>4}  .{cls}")
    print(f"\n    CARD_SELECTORS this scraper guesses: "
          f"{getattr(mod, 'CARD_SELECTORS', ())}")
    for sel in getattr(mod, "CARD_SELECTORS", ()) or ():
        try:
            n = len(soup.select(sel))
        except Exception as e:
            n = f"bad selector: {e}"
        print(f"      {sel!r} matches {n}")


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("codes", nargs="*", help="which scrapers (default: all six)")
    ap.add_argument("--save", metavar="DIR",
                    help="write each fetched page to DIR/<CODE>.html")
    ap.add_argument("--file", metavar="PATH",
                    help="parse this saved file instead of fetching (one code)")
    ap.add_argument("--diagnose", action="store_true",
                    help="do not judge the page, describe it: where the listing "
                         "data lives, how the price is marked up, and what the "
                         "block around it looks like. Use this when probe says "
                         "kept=0")
    ap.add_argument("--robots", action="store_true",
                    help="only check robots.txt for each site")
    ap.add_argument("--azerbaijan", action="store_true",
                    help="probe the Azerbaijani sources that could not be "
                         "verified from the build container")
    args = ap.parse_args()

    codes = [c.upper() for c in args.codes] or list(SITES)
    bad = [c for c in codes if c not in SITES]
    if bad:
        sys.exit(f"unknown code(s) {bad}; known: {sorted(SITES)}")

    if args.azerbaijan:
        print("Azerbaijan sources - reported blocked/unverified on 2026-11-29")
        for url in AZ_CHECKS:
            status, body, err = get(url)
            title, blocked = looks_blocked(body)
            print(f"\n  {url}")
            print(f"    status {status}  {len(body)} bytes  err={err}")
            if body and url.endswith("robots.txt"):
                dis = [l.strip() for l in body.splitlines()
                       if l.strip().lower().startswith("disallow")]
                print(f"    {len(dis)} Disallow lines; first few: {dis[:6]}")
            elif body:
                print(f"    <title> {title!r}  anti-bot hit: {blocked}")
        return

    if args.robots:
        for code in codes:
            robots_report(code)
        return

    if args.file:
        if len(codes) != 1:
            sys.exit("--file needs exactly one code")
        with open(args.file, encoding="utf-8", errors="replace") as f:
            html = f.read()
        if args.diagnose:
            diagnose(codes[0], html, f"saved {args.file}")
        else:
            probe(codes[0], html, f"saved {args.file}")
        return

    if args.save:
        os.makedirs(args.save, exist_ok=True)

    for code in codes:
        robots_report(code)
        _, url, _, _ = SITES[code]
        status, body, err = get(url)
        if err or not body:
            print(f"\n=== {code}  FETCH FAILED  status={status}  {err}")
            print(f"    the VPS could not read {url}")
            print(f"    try again through the proxy pool: the scrapers use "
                  f"packages/_helpers/stealth.py, not a plain GET like this")
            continue
        if args.save:
            path = os.path.join(args.save, f"{code}.html")
            with open(path, "w", encoding="utf-8") as f:
                f.write(body)
            print(f"\n    saved {len(body)} bytes to {path}")
        if args.diagnose:
            diagnose(code, body, f"live, status {status}")
        else:
            probe(code, body, f"live, status {status}")

    print("\nDone. A scraper that reported kept=0, an anti-bot page, or a median "
          "that is wrong for the city is NOT ready to unpause.")


if __name__ == "__main__":
    main()
